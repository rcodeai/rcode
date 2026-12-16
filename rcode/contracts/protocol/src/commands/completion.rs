use super::lexer::{encode_word, next_word, raw_initial_slash_start, Word, WordMode};
use super::parser::{self, validate_spec};
use super::{
    CommandArgCardinality, CommandArgKind, CommandAlternative, CommandCandidateSource,
    CommandCompletionContext, CommandOptionArity, CommandSpec, CompletionCandidate,
    CompletionResult, ModelCatalogCompletionCandidates, SegmentedCandidate, SegmentedSource,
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
    complete_input_inner(input, cursor, commands, context, &[])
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
    list_separator: Option<char>,
) -> Option<CompletionResult> {
    let sources = [SegmentedSource {
        key: source,
        candidates,
        list_separator,
    }];
    complete_input_with_sources(input, cursor, commands, context, &sources)
}

/// Returns completion using any number of descriptor-selected segmented sources.
///
/// Spec: PROTO-API-08
pub fn complete_input_with_sources(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    sources: &[SegmentedSource<'_>],
) -> Option<CompletionResult> {
    complete_input_inner(input, cursor, commands, context, sources)
}

/// Combines caller-owned segmented sources with the two shared catalog sources.
///
/// `model.providers` remains an ordinary contextual source in `context`.
/// Spec: PROTO-API-08
pub fn complete_input_with_catalog(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    config_sources: &[SegmentedSource<'_>],
    catalog: &ModelCatalogCompletionCandidates,
) -> Option<CompletionResult> {
    let catalog_sources = [
        SegmentedSource {
            key: "model.specs",
            candidates: &catalog.specs,
            list_separator: None,
        },
        SegmentedSource {
            key: "model.specs.csv",
            candidates: &catalog.specs_csv,
            list_separator: Some(','),
        },
    ];
    if config_sources.is_empty() {
        return complete_input_with_sources(input, cursor, commands, context, &catalog_sources);
    }

    let mut sources = Vec::with_capacity(config_sources.len() + catalog_sources.len());
    sources.extend_from_slice(config_sources);
    sources.extend_from_slice(&catalog_sources);
    complete_input_with_sources(input, cursor, commands, context, &sources)
}

fn complete_input_inner(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    sources: &[SegmentedSource<'_>],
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
    let mut slot_range_is_list = false;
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
                let list_separator =
                    segmented_source_for(&argument, sources).and_then(|source| source.list_separator);
                let list_slot = list_separator.and_then(|separator| {
                    active
                        .as_ref()
                        .and_then(|token| list_position(input, token, separator))
                });
                if list_separator.is_some() && active.is_some() && list_slot.is_none() {
                    continue;
                }
                let candidate_prefix = list_slot.as_ref().map_or(prefix_value, |slot| {
                    list_item_prefix(slot, active.as_ref().expect("list slot has an active token"))
                });
                let range = list_slot.as_ref().map_or_else(
                    || active.as_ref().map_or(cursor..cursor, |token| token.range.clone()),
                    |slot| slot.input_range.clone(),
                );
                if !claim_slot_range(
                    &range,
                    list_slot.as_ref().zip(list_separator),
                    &mut slot_range,
                    &mut slot_range_is_list,
                    &mut candidates,
                    &mut intermediate_candidates,
                    &mut replacement_range,
                ) {
                    continue;
                }
                for logical in argument_candidates(
                    &argument,
                    context,
                    prefix_value,
                    list_slot.as_ref().map(|_| candidate_prefix),
                    sources,
                ) {
                    if list_separator
                        .is_some_and(|separator| logical.value.contains(separator))
                    {
                        continue;
                    }
                    let insert_text = list_slot.as_ref().map_or_else(
                        || encode_option_value(&logical.value).into_owned(),
                        |slot| {
                            encode_list_item(
                                &logical.value,
                                slot.quote_before,
                                slot.completion_quote_after(),
                            )
                        },
                    );
                    let trailing_space = list_slot.is_none()
                        && !logical.intermediate
                        && !has_following_whitespace(input, range.end);
                    let reparses = if let Some(slot) = &list_slot {
                        option_list_candidate_reparses(
                            input,
                            &range,
                            &insert_text,
                            spec,
                            alternative_index,
                            &option.name,
                            slot,
                            logical.value.as_ref(),
                            &mut probe,
                        )
                    } else {
                        option_candidate_reparses(
                            input,
                            &range,
                            &insert_text,
                            trailing_space,
                            spec,
                            alternative_index,
                            &option.name,
                            Some(logical.value.as_ref()),
                            &mut probe,
                        )
                    };
                    if !reparses {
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
            if !claim_slot_range(
                &range,
                None,
                &mut slot_range,
                &mut slot_range_is_list,
                &mut candidates,
                &mut intermediate_candidates,
                &mut replacement_range,
            ) {
                continue;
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
                        description: option.description.clone(),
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

            let list_separator =
                segmented_source_for(argument, sources).and_then(|source| source.list_separator);
            let list_slot = list_separator.and_then(|separator| {
                active
                    .as_ref()
                    .and_then(|token| list_position(input, token, separator))
            });
            if list_separator.is_some() && active.is_some() && list_slot.is_none() {
                continue;
            }
            let candidate_prefix = list_slot.as_ref().map_or(prefix_value, |slot| {
                list_item_prefix(slot, active.as_ref().expect("list slot has an active token"))
            });
            let range = list_slot.as_ref().map_or_else(
                || {
                    argument_range(
                        input,
                        cursor,
                        positional_words.as_ref(),
                        word_index,
                        active.as_ref(),
                        argument,
                    )
                },
                |slot| slot.input_range.clone(),
            );
            if !claim_slot_range(
                &range,
                list_slot.as_ref().zip(list_separator),
                &mut slot_range,
                &mut slot_range_is_list,
                &mut candidates,
                &mut intermediate_candidates,
                &mut replacement_range,
            ) {
                continue;
            }

            for logical in argument_candidates(
                argument,
                context,
                prefix_value,
                list_slot.as_ref().map(|_| candidate_prefix),
                sources,
            ) {
                if list_separator.is_some_and(|separator| logical.value.contains(separator)) {
                    continue;
                }
                let insert_text = if let Some(slot) = &list_slot {
                    encode_list_item(
                        &logical.value,
                        slot.quote_before,
                        slot.completion_quote_after(),
                    )
                } else if alternative.options.is_empty() {
                    encode_word(&logical.value).into_owned()
                } else {
                    encode_option_value(&logical.value).into_owned()
                };
                let trailing_space = list_slot.is_none()
                    && !logical.intermediate
                    && needs_trailing_space(argument, argument_index, alternative)
                    && !has_following_whitespace(input, range.end);
                let reparses = if let Some(slot) = &list_slot {
                    argument_list_candidate_reparses(
                        input,
                        &range,
                        &insert_text,
                        spec,
                        alternative_index,
                        &argument.name,
                        slot,
                        logical.value.as_ref(),
                        &mut probe,
                    )
                } else {
                    argument_candidate_reparses(
                        input,
                        &range,
                        &insert_text,
                        trailing_space,
                        spec,
                        alternative_index,
                        &argument.name,
                        logical.value.as_ref(),
                        &mut probe,
                    )
                };
                if !reparses {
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

fn option_list_candidate_reparses(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    spec: &CommandSpec,
    intended_alternative: usize,
    intended_option: &str,
    slot: &ListSlot<'_>,
    candidate_value: &str,
    scratch: &mut String,
) -> bool {
    write_candidate_input(input, range, insert_text, false, scratch);
    let parsed = parser::parse_strict_for_completion(scratch, spec)
        .or_else(|| parser::parse_prefix_for_completion(scratch, spec));
    parsed.is_some_and(|parsed| {
        parsed.alternative_index == intended_alternative
            && parsed.options.iter().any(|option| {
                option.name == intended_option
                    && option.value.as_deref().is_some_and(|value| {
                        list_value_matches(
                            value,
                            slot.full_value.as_ref(),
                            &slot.item_range,
                            candidate_value,
                        )
                    })
            })
    })
}

fn argument_list_candidate_reparses(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    spec: &CommandSpec,
    intended_alternative: usize,
    intended_argument: &str,
    slot: &ListSlot<'_>,
    candidate_value: &str,
    scratch: &mut String,
) -> bool {
    write_candidate_input(input, range, insert_text, false, scratch);
    let parsed = parser::parse_strict_for_completion(scratch, spec)
        .or_else(|| parser::parse_prefix_for_completion(scratch, spec));
    parsed.is_some_and(|parsed| {
        parsed.alternative_index == intended_alternative
            && parsed.arguments.iter().any(|argument| {
                argument.name == intended_argument
                    && list_value_matches(
                        &argument.value,
                        slot.full_value.as_ref(),
                        &slot.item_range,
                        candidate_value,
                    )
            })
    })
}

fn list_value_matches(
    actual: &str,
    original: &str,
    item_range: &Range<usize>,
    candidate: &str,
) -> bool {
    let Some(prefix) = original.get(..item_range.start) else {
        return false;
    };
    let Some(suffix) = original.get(item_range.end..) else {
        return false;
    };
    let Some(candidate_end) = prefix.len().checked_add(candidate.len()) else {
        return false;
    };
    actual.len() == candidate_end + suffix.len()
        && actual.starts_with(prefix)
        && actual.get(prefix.len()..candidate_end) == Some(candidate)
        && actual.get(candidate_end..) == Some(suffix)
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





#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexicalQuote {
    Unquoted,
    Single,
    Double,
}

struct ListSlot<'a> {
    full_value: Cow<'a, str>,
    item_range: Range<usize>,
    input_range: Range<usize>,
    item_prefix_start: usize,
    prefix_end: usize,
    quote_before: LexicalQuote,
    quote_after: LexicalQuote,
    unclosed_token: bool,
}

impl ListSlot<'_> {
    fn completion_quote_after(&self) -> LexicalQuote {
        if self.unclosed_token {
            LexicalQuote::Unquoted
        } else {
            self.quote_after
        }
    }
}
fn claim_slot_range(
    range: &Range<usize>,
    list_slot: Option<(&ListSlot<'_>, char)>,
    slot_range: &mut Option<Range<usize>>,
    slot_range_is_list: &mut bool,
    candidates: &mut Vec<CompletionCandidate>,
    intermediate_candidates: &mut Vec<bool>,
    replacement_range: &mut Option<Range<usize>>,
) -> bool {
    let protects_list = list_slot
        .is_some_and(|(slot, separator)| slot.full_value.contains(separator));
    if let Some(existing) = slot_range.as_ref() {
        if existing != range {
            if !protects_list || *slot_range_is_list {
                return false;
            }
            candidates.clear();
            intermediate_candidates.clear();
            *replacement_range = None;
            *slot_range = Some(range.clone());
            *slot_range_is_list = true;
            return true;
        }
        *slot_range_is_list |= protects_list;
        return true;
    }
    *slot_range = Some(range.clone());
    *slot_range_is_list = protects_list;
    true
}


fn segmented_source_for<'a>(
    argument: &super::CommandArgSpec,
    sources: &'a [SegmentedSource<'a>],
) -> Option<&'a SegmentedSource<'a>> {
    let Some(CommandCandidateSource::Context { key }) = &argument.candidate_source else {
        return None;
    };
    sources.iter().find(|source| source.key == key.as_str())
}

fn list_item_prefix<'a>(slot: &ListSlot<'_>, active: &'a ActiveToken<'_>) -> &'a str {
    let end = slot.prefix_end.min(slot.item_range.end);
    let start = slot.item_prefix_start.min(end);
    active
        .prefix
        .get(start..end)
        .expect("list item prefix uses decoded UTF-8 boundaries")
        .trim_end_matches(char::is_whitespace)
}

fn list_position<'a>(
    input: &'a str,
    active: &ActiveToken<'_>,
    separator: char,
) -> Option<ListSlot<'a>> {
    let word = next_word(input, active.range.start, WordMode::Tolerant)
        .ok()
        .flatten()?;
    if word.span != active.range || !word.decoded.starts_with(active.prefix.as_ref()) {
        return None;
    }
    let prefix_end = active.prefix.len();
    let item_start = active
        .prefix
        .rfind(separator)
        .map_or(0, |index| index + separator.len_utf8());
    let item_end = word
        .decoded
        .get(prefix_end..)?
        .find(separator)
        .map_or(word.decoded.len(), |index| prefix_end + index);
    let item = word.decoded.get(item_start..item_end)?;
    let leading = item.len() - item.trim_start_matches(char::is_whitespace).len();
    let item_prefix_start = item_start + leading;
    let item_range = if leading == item.len() {
        item_prefix_start..item_prefix_start
    } else {
        item_prefix_start..item_start + item.trim_end_matches(char::is_whitespace).len()
    };
    let unclosed_token = word.ambiguity_start.is_some();
    let (input_range, quote_before, quote_after) = decoded_item_source_range(
        input,
        word.span.clone(),
        word.decoded.as_ref(),
        &item_range,
    )?;
    Some(ListSlot {
        full_value: word.decoded,
        item_range,
        input_range,
        item_prefix_start,
        prefix_end,
        quote_before,
        quote_after,
        unclosed_token,
    })
}

fn decoded_item_source_range(
    input: &str,
    token_range: Range<usize>,
    decoded: &str,
    item_range: &Range<usize>,
) -> Option<(Range<usize>, LexicalQuote, LexicalQuote)> {
    if item_range.start > item_range.end
        || item_range.end > decoded.len()
        || !decoded.is_char_boundary(item_range.start)
        || !decoded.is_char_boundary(item_range.end)
    {
        return None;
    }
    let raw = input.get(token_range.clone())?;
    let mut cursor = 0;
    let mut decoded_offset = 0;
    let mut quote = LexicalQuote::Unquoted;
    let mut selected: Option<(Range<usize>, LexicalQuote, LexicalQuote)> = None;
    let mut insertion: Option<(usize, LexicalQuote)> = None;
    let mut trailing_escape = false;

    while cursor < raw.len() {
        let character = raw[cursor..].chars().next()?;
        let width = character.len_utf8();
        match quote {
            LexicalQuote::Unquoted => match character {
                '\'' => {
                    cursor += width;
                    quote = LexicalQuote::Single;
                    if item_range.is_empty() && decoded_offset == item_range.start {
                        insertion = Some((token_range.start + cursor, quote));
                    }
                }
                '"' => {
                    cursor += width;
                    quote = LexicalQuote::Double;
                    if item_range.is_empty() && decoded_offset == item_range.start {
                        insertion = Some((token_range.start + cursor, quote));
                    }
                }
                '\\' => {
                    let raw_start = cursor;
                    cursor += width;
                    let Some(escaped) = raw[cursor..].chars().next() else {
                        trailing_escape = true;
                        break;
                    };
                    cursor += escaped.len_utf8();
                    emit_decoded_character(
                        decoded,
                        &mut decoded_offset,
                        escaped,
                        token_range.start + raw_start,
                        token_range.start + cursor,
                        quote,
                        item_range,
                        &mut selected,
                        &mut insertion,
                    )?;
                }
                character if character.is_whitespace() => return None,
                _ => {
                    emit_decoded_character(
                        decoded,
                        &mut decoded_offset,
                        character,
                        token_range.start + cursor,
                        token_range.start + cursor + width,
                        quote,
                        item_range,
                        &mut selected,
                        &mut insertion,
                    )?;
                    cursor += width;
                }
            },
            LexicalQuote::Single => {
                if character == '\'' {
                    cursor += width;
                    quote = LexicalQuote::Unquoted;
                } else {
                    emit_decoded_character(
                        decoded,
                        &mut decoded_offset,
                        character,
                        token_range.start + cursor,
                        token_range.start + cursor + width,
                        quote,
                        item_range,
                        &mut selected,
                        &mut insertion,
                    )?;
                    cursor += width;
                }
            }
            LexicalQuote::Double => match character {
                '"' => {
                    cursor += width;
                    quote = LexicalQuote::Unquoted;
                }
                '\\' => {
                    let raw_start = cursor;
                    cursor += width;
                    let Some(escaped) = raw[cursor..].chars().next() else {
                        trailing_escape = true;
                        break;
                    };
                    let escaped_width = escaped.len_utf8();
                    cursor += escaped_width;
                    if escaped == '"' || escaped == '\\' {
                        emit_decoded_character(
                            decoded,
                            &mut decoded_offset,
                            escaped,
                            token_range.start + raw_start,
                            token_range.start + cursor,
                            quote,
                            item_range,
                            &mut selected,
                            &mut insertion,
                        )?;
                    } else {
                        emit_decoded_character(
                            decoded,
                            &mut decoded_offset,
                            '\\',
                            token_range.start + raw_start,
                            token_range.start + raw_start + 1,
                            quote,
                            item_range,
                            &mut selected,
                            &mut insertion,
                        )?;
                        emit_decoded_character(
                            decoded,
                            &mut decoded_offset,
                            escaped,
                            token_range.start + raw_start + 1,
                            token_range.start + cursor,
                            quote,
                            item_range,
                            &mut selected,
                            &mut insertion,
                        )?;
                    }
                }
                _ => {
                    emit_decoded_character(
                        decoded,
                        &mut decoded_offset,
                        character,
                        token_range.start + cursor,
                        token_range.start + cursor + width,
                        quote,
                        item_range,
                        &mut selected,
                        &mut insertion,
                    )?;
                    cursor += width;
                }
            },
        }
    }
    if decoded_offset != decoded.len() {
        return None;
    }

    let (mut raw_range, quote_before, mut quote_after) = if item_range.is_empty() {
        let (offset, quote) = insertion?;
        (offset..offset, quote, quote)
    } else {
        selected?
    };
    if trailing_escape && item_range.end == decoded.len() {
        raw_range.end = token_range.end;
    }
    if raw_range.end > token_range.end {
        return None;
    }
    if trailing_escape {
        quote_after = quote;
    }
    Some((raw_range, quote_before, quote_after))
}

fn emit_decoded_character(
    decoded: &str,
    decoded_offset: &mut usize,
    character: char,
    raw_start: usize,
    raw_end: usize,
    quote: LexicalQuote,
    item_range: &Range<usize>,
    selected: &mut Option<(Range<usize>, LexicalQuote, LexicalQuote)>,
    insertion: &mut Option<(usize, LexicalQuote)>,
) -> Option<()> {
    if decoded.get(*decoded_offset..)?.chars().next()? != character {
        return None;
    }
    let next_offset = *decoded_offset + character.len_utf8();
    if item_range.is_empty() {
        if *decoded_offset == item_range.start {
            *insertion = Some((raw_start, quote));
        } else if next_offset == item_range.start {
            *insertion = Some((raw_end, quote));
        }
    } else if *decoded_offset < item_range.end && next_offset > item_range.start {
        if let Some((range, _, after)) = selected {
            range.end = raw_end;
            *after = quote;
        } else {
            *selected = Some((raw_start..raw_end, quote, quote));
        }
    }
    *decoded_offset = next_offset;
    Some(())
}

fn encode_list_item(
    value: &str,
    quote_before: LexicalQuote,
    quote_after: LexicalQuote,
) -> String {
    let mut encoded = String::with_capacity(value.len().saturating_add(4));
    match quote_before {
        LexicalQuote::Unquoted => {}
        LexicalQuote::Single => encoded.push('\''),
        LexicalQuote::Double => encoded.push('"'),
    }
    encoded.push_str(encode_word(value).as_ref());
    match quote_after {
        LexicalQuote::Unquoted => {}
        LexicalQuote::Single => encoded.push('\''),
        LexicalQuote::Double => encoded.push('"'),
    }
    encoded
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
    segmented_prefix: Option<&str>,
    sources: &'a [SegmentedSource<'a>],
) -> Vec<LogicalCandidate<'a>> {
    let mut candidates = Vec::new();
    match &argument.kind {
        CommandArgKind::Literal { value, description } => {
            if value.starts_with(prefix) && !value.chars().any(is_line_terminator) {
                candidates.push(fixed_candidate(value, description));
            }
        }
        CommandArgKind::Choice { values } => {
            for choice in values {
                if choice.value.starts_with(prefix)
                    && !choice.value.chars().any(is_line_terminator)
                {
                    candidates.push(fixed_candidate(&choice.value, &choice.description));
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
                    let title = session
                        .title
                        .as_deref()
                        .filter(|title| !title.trim().is_empty());
                    let mut label = super::short_session_id(&session.id);
                    if let Some(title) = title {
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
                            description: title.map_or_else(
                                || Cow::Borrowed("session"),
                                super::safe_display_text,
                            ),
                            intermediate: false,
                        },
                        &argument.kind,
                    );
                }
            }
        }
        Some(CommandCandidateSource::Context { key }) => {
            if let Some(source) = segmented_source_for(argument, sources) {
                append_segmented_candidates(
                    &mut candidates,
                    source.candidates,
                    &argument.kind,
                    segmented_prefix.unwrap_or(prefix),
                );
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
            .find(|boundary| boundary.end > prefix.len());
        let (end, description, intermediate) = match boundary {
            Some(boundary) => (boundary.end, boundary.description, true),
            None
                if leaf
                    .boundaries
                    .last()
                    .is_some_and(|boundary| boundary.end == leaf.value.len()) =>
            {
                continue;
            }
            None => (leaf.value.len(), leaf.description.as_str(), false),
        };
        let value = &leaf.value[..end];
        push_provider_candidate(
            candidates,
            LogicalCandidate {
                value: Cow::Borrowed(value),
                label: Cow::Borrowed(if intermediate || leaf.label.is_empty() {
                    value
                } else {
                    &leaf.label
                }),
                description: Cow::Borrowed(description),
                intermediate,
            },
            kind,
        );
    }
}

fn valid_segment_boundaries(candidate: &SegmentedCandidate) -> bool {
    let mut previous = 0;
    candidate.boundaries.iter().all(|boundary| {
        let valid = boundary.end > previous
            && boundary.end <= candidate.value.len()
            && candidate.value.is_char_boundary(boundary.end);
        previous = boundary.end;
        valid
    })
}

fn valid_dynamic_description(description: &str) -> bool {
    !description.trim().is_empty() && !description.chars().any(char::is_control)
}


fn push_provider_candidate<'a>(
    candidates: &mut Vec<LogicalCandidate<'a>>,
    candidate: LogicalCandidate<'a>,
    kind: &CommandArgKind,
) {
    if !parser::matches_kind(kind, candidate.value.as_ref())
        || candidate.value.chars().any(is_line_terminator)
        || !valid_dynamic_description(candidate.description.as_ref())
        || candidates.iter().any(|existing| {
            existing.value == candidate.value && existing.intermediate == candidate.intermediate
        })
    {
        return;
    }
    candidates.push(candidate);
}

fn fixed_candidate<'a>(value: &'a str, description: &'a str) -> LogicalCandidate<'a> {
    LogicalCandidate {
        value: Cow::Borrowed(value),
        label: Cow::Borrowed(value),
        description: Cow::Borrowed(description),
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
