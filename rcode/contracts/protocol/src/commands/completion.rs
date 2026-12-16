use super::lexer::{encode_word, next_word, raw_initial_slash_start, Word, WordMode};
use super::parser::{self, validate_spec};
use super::{
    CommandArgCardinality, CommandArgKind, CommandAlternative, CommandCandidateSource,
    CommandCompletionContext, CommandOptionArity, CommandSpec, CompletionCandidate,
    CompletionResult, SegmentedCandidate,
};
use std::borrow::Cow;
use std::collections::HashSet;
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
    complete_input_inner(input, cursor, commands, context, None)
}

/// Returns grammar-aware completion using segmented leaves for one context source.
///
/// Spec: PROTO-API-08
pub fn complete_input_with_segments(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    source: &str,
    candidates: &[SegmentedCandidate],
) -> Option<CompletionResult> {
    complete_input_inner(input, cursor, commands, context, Some((source, candidates)))
}

fn complete_input_inner(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    segmented_source: Option<(&str, &[SegmentedCandidate])>,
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

    let mut candidates: Vec<CompletionCandidate> = Vec::new();
    let mut intermediate_candidates = Vec::new();
    let mut replacement_range: Option<Range<usize>> = None;
    let mut slot_range: Option<Range<usize>> = None;
    let mut has_viable_match = false;
    let mut probe = String::with_capacity(input.len());
    for (alternative_index, alternative) in spec.grammar.alternatives.iter().enumerate() {
        let option_scan =
            parser::scan_option_words(prefix, &complete_words, &alternative.options);
        let positional_words: Cow<'_, [Word<'_>]> = if alternative.options.is_empty() {
            Cow::Borrowed(complete_words.as_slice())
        } else {
            Cow::Owned(
                option_scan
                    .positional_indices
                    .iter()
                    .map(|index| complete_words[*index].clone())
                    .collect(),
            )
        };
        let empty_active = ActiveToken {
            prefix: Cow::Borrowed(""),
            range: cursor..cursor,
        };
        let raw_probe_active = active.as_ref().unwrap_or(&empty_active);
        let raw_probe_states = complete_sequence(
            input,
            arguments_start,
            input_before_slot,
            prefix_value,
            spec,
            alternative_index,
            alternative,
            positional_words.as_ref(),
            0,
            Some(raw_probe_active),
        );
        let raw_start = raw_remainder_slot_start(
            input,
            arguments_start,
            alternative,
            positional_words.as_ref(),
            &raw_probe_states,
        );
        let pending_span = option_scan
            .pending_value
            .map(|pending| pending.option_span);
        let invalid_option = option_scan.issue_spans.iter().any(|issue| {
            if raw_start.is_some_and(|raw_start| issue.start >= raw_start) {
                return false;
            }
            pending_span != Some(*issue)
        });
        if invalid_option {
            continue;
        }

        let raw_slot = raw_probe_states.iter().any(|state| {
            matches!(
                state,
                CompletionState::Slot { argument_index, .. }
                    if matches!(
                        &alternative.arguments[*argument_index].kind,
                        CommandArgKind::RawRemainder
                    )
            )
        });
        let option_value_slot = option_scan.pending_value.filter(|_| {
            !raw_slot
                && active.as_ref().map_or(true, |token| {
                    !is_active_option_prefix(input, cursor, token)
                })
        });
        let option_name_prefix = active
            .as_ref()
            .is_some_and(|token| is_active_option_prefix(input, cursor, token));
        let option_name_slot = !alternative.options.is_empty()
            && !raw_slot
            && !option_scan.options_ended
            && option_scan.pending_value.is_none()
            && (active.is_none() || option_name_prefix);

        let states = complete_sequence(
            input,
            arguments_start,
            input_before_slot,
            prefix_value,
            spec,
            alternative_index,
            alternative,
            positional_words.as_ref(),
            0,
            active.as_ref(),
        );
        has_viable_match |= !states.is_empty();

        if let Some(pending) = option_value_slot {
            let option = &alternative.options[pending.option_index];
            if let CommandOptionArity::Value {
                kind,
                candidate_source,
            } = &option.arity
            {
                has_viable_match = true;
                let argument = super::CommandArgSpec {
                    name: option.name.clone(),
                    kind: kind.clone(),
                    cardinality: CommandArgCardinality::Required,
                    candidate_source: candidate_source.clone(),
                };
                let range = active
                    .as_ref()
                    .map_or(cursor..cursor, |token| token.range.clone());
                if slot_range
                    .as_ref()
                    .is_some_and(|existing| existing != &range)
                {
                    continue;
                }
                if slot_range.is_none() {
                    slot_range = Some(range.clone());
                }
                for logical in argument_candidates(
                    &argument,
                    context,
                    prefix_value,
                    segmented_source,
                ) {
                    let insert_text = encode_option_value(&logical.value).into_owned();
                    let trailing_space = !logical.intermediate
                        && !has_following_whitespace(input, range.end);
                    if !option_candidate_reparses(
                        input,
                        &range,
                        &insert_text,
                        trailing_space,
                        spec,
                        alternative_index,
                        &option.name,
                        Some(logical.value.as_ref()),
                        &mut probe,
                    ) {
                        continue;
                    }
                    if replacement_range.is_none() {
                        replacement_range = Some(range.clone());
                    }
                    if candidates
                        .iter()
                        .zip(&intermediate_candidates)
                        .any(|(existing, existing_intermediate)| {
                            existing.insert_text == insert_text
                                && existing.trailing_space == trailing_space
                                && *existing_intermediate == logical.intermediate
                        })
                    {
                        continue;
                    }
                    candidates.push(CompletionCandidate {
                        insert_text,
                        label: logical.label.into_owned(),
                        description: logical.description.into_owned(),
                        trailing_space,
                    });
                    intermediate_candidates.push(logical.intermediate);
                }
            }
        }

        if option_name_slot {
            has_viable_match = true;
            let range = active
                .as_ref()
                .map_or(cursor..cursor, |token| token.range.clone());
            if slot_range
                .as_ref()
                .is_some_and(|existing| existing != &range)
            {
                continue;
            }
            if slot_range.is_none() {
                slot_range = Some(range.clone());
            }
            for option in &alternative.options {
                if !option.repeatable
                    && option_scan
                        .occurrences
                        .iter()
                        .any(|occurrence| occurrence.name == option.name)
                {
                    continue;
                }
                let long = format!("--{}", option.long);
                let mut spellings = vec![long];
                if let Some(short) = option.short {
                    spellings.push(format!("-{short}"));
                }
                for insert_text in spellings {
                    if !insert_text.starts_with(prefix_value) {
                        continue;
                    }
                    let trailing_space = !has_following_whitespace(input, range.end);
                    if !option_candidate_reparses(
                        input,
                        &range,
                        &insert_text,
                        trailing_space,
                        spec,
                        alternative_index,
                        &option.name,
                        None,
                        &mut probe,
                    ) {
                        continue;
                    }
                    if replacement_range.is_none() {
                        replacement_range = Some(range.clone());
                    }
                    if candidates
                        .iter()
                        .zip(&intermediate_candidates)
                        .any(|(existing, existing_intermediate)| {
                            existing.insert_text == insert_text
                                && existing.trailing_space == trailing_space
                                && !*existing_intermediate
                        })
                    {
                        continue;
                    }
                    candidates.push(CompletionCandidate {
                        label: insert_text.clone(),
                        insert_text,
                        description: String::new(),
                        trailing_space,
                    });
                    intermediate_candidates.push(false);
                }
            }
        }

        if option_value_slot.is_some()
            || (option_name_prefix
                && (option_name_slot || option_scan.pending_value.is_some()))
        {
            continue;
        }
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
                positional_words.as_ref(),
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

            for logical in argument_candidates(argument, context, prefix_value, segmented_source) {
                let insert_text = if alternative.options.is_empty() {
                    encode_word(&logical.value).into_owned()
                } else {
                    encode_option_value(&logical.value).into_owned()
                };
                let trailing_space = !logical.intermediate
                    && needs_trailing_space(argument, argument_index, alternative)
                    && !has_following_whitespace(input, range.end);
                if !argument_candidate_reparses(
                    input,
                    &range,
                    &insert_text,
                    trailing_space,
                    spec,
                    alternative_index,
                    &argument.name,
                    logical.value.as_ref(),
                    &mut probe,
                ) {
                    continue;
                }
                if replacement_range.is_none() {
                    replacement_range = Some(range.clone());
                }
                if candidates
                    .iter()
                    .zip(&intermediate_candidates)
                    .any(|(existing, existing_intermediate)| {
                        existing.insert_text == insert_text
                            && existing.trailing_space == trailing_space
                            && *existing_intermediate == logical.intermediate
                    })
                {
                    continue;
                }
                candidates.push(CompletionCandidate {
                    insert_text,
                    label: logical.label.into_owned(),
                    description: logical.description.into_owned(),
                    trailing_space,
                });
                intermediate_candidates.push(logical.intermediate);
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

fn is_active_option_prefix(input: &str, cursor: usize, token: &ActiveToken<'_>) -> bool {
    let Some(raw) = input.get(token.range.start..cursor) else {
        return false;
    };
    if raw != token.prefix.as_ref() {
        return false;
    }
    if raw == "-" || raw.starts_with("--") {
        return true;
    }
    raw.strip_prefix('-')
        .and_then(|suffix| suffix.chars().next())
        .is_some_and(|character| !character.is_ascii_digit())
}

fn encode_option_value(value: &str) -> Cow<'_, str> {
    let encoded = encode_word(value);
    if !value.starts_with('-') || encoded.starts_with('"') {
        return encoded;
    }

    let mut quoted = String::with_capacity(value.len().saturating_add(2));
    quoted.push('"');
    for character in value.chars() {
        if matches!(character, '"' | '\\') {
            quoted.push('\\');
        }
        quoted.push(character);
    }
    quoted.push('"');
    Cow::Owned(quoted)
}

fn raw_remainder_slot_start(
    input: &str,
    arguments_start: usize,
    alternative: &CommandAlternative,
    words: &[Word<'_>],
    states: &[CompletionState],
) -> Option<usize> {
    for state in states {
        let CompletionState::Slot {
            argument_index,
            word_index,
        } = state
        else {
            continue;
        };
        if !matches!(
            &alternative.arguments.get(*argument_index)?.kind,
            CommandArgKind::RawRemainder
        ) {
            continue;
        }
        let from = word_index
            .checked_sub(1)
            .and_then(|index| words.get(index))
            .map_or(arguments_start, |word| word.span.end);
        return Some(
            input[from..]
                .char_indices()
                .find_map(|(offset, character)| {
                    (!character.is_whitespace()).then_some(from + offset)
                })
                .unwrap_or(input.len()),
        );
    }
    None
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

fn option_candidate_reparses(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    trailing_space: bool,
    spec: &CommandSpec,
    intended_alternative: usize,
    intended_option: &str,
    intended_value: Option<&str>,
    scratch: &mut String,
) -> bool {
    let inserted_range = write_candidate_input(input, range, insert_text, trailing_space, scratch);
    let parsed = parser::parse_strict_for_completion(scratch, spec)
        .or_else(|| parser::parse_prefix_for_completion(scratch, spec));
    parsed.is_some_and(|parsed| {
        parsed.alternative_index == intended_alternative
            && parsed.options.iter().any(|option| {
                option.name == intended_option
                    && (match intended_value {
                        Some(value) => {
                            option.value.as_deref() == Some(value)
                                && option.value_span.is_some_and(|span| {
                                    span.start == inserted_range.start
                                        && span.end == inserted_range.end
                                })
                        }
                        None => {
                            option.option_span.start == inserted_range.start
                                && option.option_span.end == inserted_range.end
                        }
                    })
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





struct LogicalCandidate<'a> {
    value: Cow<'a, str>,
    label: Cow<'a, str>,
    description: Cow<'a, str>,
    intermediate: bool,
}

fn argument_candidates<'a>(
    argument: &'a super::CommandArgSpec,
    context: &'a CommandCompletionContext,
    prefix: &str,
    segmented_source: Option<(&str, &'a [SegmentedCandidate])>,
) -> Vec<LogicalCandidate<'a>> {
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
                    let mut label = super::short_session_id(&session.id);
                    if let Some(title) = &session.title {
                        label.push_str(" (");
                        label.push_str(super::safe_display_text(title).as_ref());
                        label.push(')');
                    }
                    label.push_str(" — ");
                    label.push_str(&super::session_directory_label(
                        session.directory.as_deref(),
                    ));
                    if session.focused {
                        label.push_str(" [*]");
                    }
                    if session.busy {
                        label.push_str(" [~]");
                    }
                    push_provider_candidate(
                        &mut candidates,
                        LogicalCandidate {
                            value: Cow::Borrowed(&session.id.0),
                            label: Cow::Owned(label),
                            description: session.title.as_deref().map_or_else(
                                || Cow::Borrowed("session"),
                                |title| super::safe_display_text(title),
                            ),
                            intermediate: false,
                        },
                        &argument.kind,
                    );
                }
            }
        }
        Some(CommandCandidateSource::Context { key }) => {
            let segmented_values = segmented_source
                .filter(|(source, _)| *source == key.as_str())
                .map(|(_, values)| values);
            if let Some(values) = segmented_values {
                append_segmented_candidates(&mut candidates, values, &argument.kind, prefix);
            } else if let Some(values) = context.contextual_candidates.get(key) {
                for candidate in values {
                    if candidate.value.starts_with(prefix) {
                        push_provider_candidate(
                            &mut candidates,
                            LogicalCandidate {
                                value: Cow::Borrowed(&candidate.value),
                                label: Cow::Borrowed(&candidate.label),
                                description: Cow::Borrowed(&candidate.description),
                                intermediate: false,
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

fn append_segmented_candidates<'a>(
    candidates: &mut Vec<LogicalCandidate<'a>>,
    leaves: &'a [SegmentedCandidate],
    kind: &CommandArgKind,
    prefix: &str,
) {
    let mut intermediate_stops = HashSet::new();
    for leaf in leaves {
        if !leaf.value.starts_with(prefix)
            || !parser::matches_kind(kind, &leaf.value)
            || leaf.value.chars().any(is_line_terminator)
            || !valid_segment_boundaries(leaf)
        {
            continue;
        }

        let boundary = leaf
            .boundaries
            .iter()
            .copied()
            .find(|boundary| *boundary > prefix.len());
        let (end, intermediate) = boundary.map_or((leaf.value.len(), false), |end| (end, true));
        let value = &leaf.value[..end];
        if intermediate && !intermediate_stops.insert(value) {
            continue;
        }
        push_provider_candidate(
            candidates,
            LogicalCandidate {
                value: Cow::Borrowed(value),
                label: Cow::Borrowed(value),
                description: Cow::Borrowed(""),
                intermediate,
            },
            kind,
        );
    }
}

fn valid_segment_boundaries(candidate: &SegmentedCandidate) -> bool {
    let mut previous = 0;
    candidate.boundaries.iter().all(|&boundary| {
        let valid = boundary > previous
            && boundary < candidate.value.len()
            && candidate.value.is_char_boundary(boundary);
        previous = boundary;
        valid
    })
}

fn push_provider_candidate<'a>(
    candidates: &mut Vec<LogicalCandidate<'a>>,
    candidate: LogicalCandidate<'a>,
    kind: &CommandArgKind,
) {
    if !parser::matches_kind(kind, candidate.value.as_ref())
        || candidate.value.chars().any(is_line_terminator)
        || candidates.iter().any(|existing| {
            existing.value == candidate.value && existing.intermediate == candidate.intermediate
        })
    {
        return;
    }
    candidates.push(candidate);
}

fn fixed_candidate(value: &str) -> LogicalCandidate<'_> {
    LogicalCandidate {
        value: Cow::Borrowed(value),
        label: Cow::Borrowed(value),
        description: Cow::Borrowed(""),
        intermediate: false,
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
