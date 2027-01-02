use super::lexer::{encode_word, next_word, raw_initial_slash_start, Word, WordMode};
use super::parser::{self, validate_spec};
use super::{
    compact_branch_label_syntax, compact_hint_syntax, compact_usage_syntax, safe_display_text,
    CommandAlternative, CommandArgCardinality, CommandArgKind, CommandCandidateSource,
    CommandCandidateValue, CommandCompletionContext, CommandCompletionSlot, CommandLexQuote,
    CommandOptionArity, CommandRawSyntaxSource, CommandSpec, CommandSyntax, CommandSyntaxRole,
    CommandSyntaxSpan, CompletionCandidate, CompletionResult, ModelCatalogCompletionCandidates,
    RawSyntax, SegmentedCandidate, SegmentedSource,
};
use std::borrow::Cow;
use std::ops::Range;
#[path = "raw_completion.rs"]
mod raw_completion;
pub(super) use raw_completion::raw_root_key;

/// Local-only semantic syntax metadata accompanying a plain completion result.
///
/// Not serialized; semantic styles never appear on the wire.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionSyntax {
    /// Parallel to `CompletionResult::candidates`; `Some` only for generated command/grammar
    /// syntax labels, with spans covering that label's bytes.
    pub candidate_labels: Vec<Option<CommandSyntax>>,
    /// The completion hint text with spans covering only generated syntax bytes.
    pub hint: CommandSyntax,
}

struct CompletionOutcome {
    result: CompletionResult,
    syntax: Option<CompletionSyntax>,
}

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
    complete_input_inner(input, cursor, commands, context, &[], &[], false)
        .map(|outcome| outcome.result)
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
    complete_input_inner(input, cursor, commands, context, &sources, &[], false)
        .map(|outcome| outcome.result)
}

/// Returns completion using descriptor-selected segmented sources and keyed raw syntax hints.
///
/// Spec: PROTO-API-08
pub fn complete_input_with_raw_syntax(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    sources: &[SegmentedSource<'_>],
    raw_syntax: &[&CommandRawSyntaxSource],
) -> Option<CompletionResult> {
    complete_input_inner(input, cursor, commands, context, sources, raw_syntax, false)
        .map(|outcome| outcome.result)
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
    complete_input_with_raw_syntax(input, cursor, commands, context, sources, &[])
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
    complete_input_with_catalog_and_raw_syntax(
        input,
        cursor,
        commands,
        context,
        config_sources,
        &[],
        catalog,
    )
}

/// Combines segmented sources and keyed raw syntax sources with the shared catalog sources.
///
/// Spec: PROTO-API-08
pub fn complete_input_with_catalog_and_raw_syntax(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    config_sources: &[SegmentedSource<'_>],
    raw_syntax: &[&CommandRawSyntaxSource],
    catalog: &ModelCatalogCompletionCandidates,
) -> Option<CompletionResult> {
    complete_input_with_catalog_and_raw_syntax_inner(
        input,
        cursor,
        commands,
        context,
        config_sources,
        raw_syntax,
        catalog,
        false,
    )
    .map(|outcome| outcome.result)
}

/// Local-only completion variant exposing semantic syntax ranges alongside the plain result.
///
/// The returned result is identical to [`complete_input_with_catalog_and_raw_syntax`].
/// Spec: PROTO-API-08
pub fn complete_input_with_syntax_spans(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    config_sources: &[SegmentedSource<'_>],
    raw_syntax: &[&CommandRawSyntaxSource],
    catalog: &ModelCatalogCompletionCandidates,
) -> Option<(CompletionResult, CompletionSyntax)> {
    let outcome = complete_input_with_catalog_and_raw_syntax_inner(
        input,
        cursor,
        commands,
        context,
        config_sources,
        raw_syntax,
        catalog,
        true,
    )?;
    let syntax = outcome
        .syntax
        .expect("syntax metadata is built when requested");
    Some((outcome.result, syntax))
}

fn complete_input_with_catalog_and_raw_syntax_inner(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    config_sources: &[SegmentedSource<'_>],
    raw_syntax: &[&CommandRawSyntaxSource],
    catalog: &ModelCatalogCompletionCandidates,
    include_syntax: bool,
) -> Option<CompletionOutcome> {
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
        return complete_input_inner(
            input,
            cursor,
            commands,
            context,
            &catalog_sources,
            raw_syntax,
            include_syntax,
        );
    }

    let mut sources = Vec::with_capacity(config_sources.len() + catalog_sources.len());
    sources.extend_from_slice(config_sources);
    sources.extend_from_slice(&catalog_sources);
    complete_input_inner(
        input,
        cursor,
        commands,
        context,
        &sources,
        raw_syntax,
        include_syntax,
    )
}
/// Returns the tolerant lexical command name, completed decoded words, active decoded prefix,
/// and active token quote style at `cursor` without performing I/O (`PROTO-API-08`).
pub fn command_completion_slot(input: &str, cursor: usize) -> Option<CommandCompletionSlot> {
    let cursor = clamp_cursor(input, cursor);
    if input.chars().any(is_line_terminator) {
        return None;
    }
    let prefix = &input[..cursor];
    let command_start = raw_initial_slash_start(prefix)?;
    let command_word = next_word(prefix, command_start, WordMode::Tolerant)
        .ok()
        .flatten()?;
    if !command_word.decoded.starts_with('/') {
        return None;
    }
    let command_has_separator = prefix[command_word.span.end..]
        .chars()
        .next()
        .is_some_and(char::is_whitespace);
    if !command_has_separator {
        return None;
    }
    let mut words = Vec::new();
    let mut scan_from = command_word.span.end;
    while let Some(word) = next_word(prefix, scan_from, WordMode::Tolerant)
        .ok()
        .flatten()
    {
        if word.span.end <= scan_from {
            return None;
        }
        scan_from = word.span.end;
        words.push(word);
    }
    let (active_prefix, active_quote) = if words.last().is_some_and(|word| word.span.end == cursor)
    {
        let active = words.pop().expect("last word was checked");
        let quote = active_quote_style(&prefix[active.span.start..cursor]);
        (active.decoded.into_owned(), quote)
    } else {
        (String::new(), CommandLexQuote::None)
    };
    Some(CommandCompletionSlot {
        command_name: command_word.decoded.into_owned(),
        completed: words
            .into_iter()
            .map(|word| word.decoded.into_owned())
            .collect(),
        active_prefix,
        active_quote,
    })
}

fn active_quote_style(raw_prefix: &str) -> CommandLexQuote {
    let mut quote = CommandLexQuote::None;
    let mut chars = raw_prefix.chars();
    let mut started_single = false;
    let mut started_double = false;
    if let Some(first) = raw_prefix.chars().next() {
        started_single = first == '\'';
        started_double = first == '"';
    }
    while let Some(ch) = chars.next() {
        match quote {
            CommandLexQuote::None => match ch {
                '\'' => quote = CommandLexQuote::Single,
                '"' => quote = CommandLexQuote::Double,
                '\\' => {
                    let _ = chars.next();
                }
                _ => {}
            },
            CommandLexQuote::Single => {
                if ch == '\'' {
                    quote = CommandLexQuote::None;
                }
            }
            CommandLexQuote::Double => match ch {
                '"' => quote = CommandLexQuote::None,
                '\\' => {
                    let _ = chars.next();
                }
                _ => {}
            },
        }
    }
    match quote {
        CommandLexQuote::Single => CommandLexQuote::Single,
        CommandLexQuote::Double => CommandLexQuote::Double,
        CommandLexQuote::None if started_single => CommandLexQuote::Single,
        CommandLexQuote::None if started_double => CommandLexQuote::Double,
        CommandLexQuote::None => CommandLexQuote::None,
    }
}

fn is_fs_path_context_key(key: &str) -> bool {
    matches!(key, "fs.dirs" | "fs.paths")
}

fn is_directory_path_value(value: &str) -> bool {
    value.ends_with('/') || value.ends_with('\\')
}

fn encode_unquoted_path_word(value: &str, escape_leading_dash: bool) -> String {
    let mut encoded = String::with_capacity(value.len().saturating_add(4));
    for (index, ch) in value.char_indices() {
        let needs_escape = ch.is_whitespace()
            || matches!(ch, '\\' | '"' | '\'')
            || (escape_leading_dash && index == 0 && ch == '-');
        if needs_escape {
            encoded.push('\\');
        }
        encoded.push(ch);
    }
    encoded
}

fn encode_double_quoted_word(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len().saturating_add(2));
    encoded.push('"');
    for ch in value.chars() {
        if matches!(ch, '"' | '\\') {
            encoded.push('\\');
        }
        encoded.push(ch);
    }
    encoded.push('"');
    encoded
}

fn encode_path_candidate(
    value: &str,
    quote: CommandLexQuote,
    intermediate: bool,
    escape_leading_dash: bool,
) -> (String, Option<usize>) {
    match quote {
        CommandLexQuote::None => (encode_unquoted_path_word(value, escape_leading_dash), None),
        CommandLexQuote::Single if !value.contains('\'') => {
            let encoded = format!("'{value}'");
            let cursor_offset = intermediate.then(|| encoded.len().saturating_sub(1));
            (encoded, cursor_offset)
        }
        CommandLexQuote::Single | CommandLexQuote::Double => {
            let encoded = encode_double_quoted_word(value);
            let cursor_offset = intermediate.then(|| encoded.len().saturating_sub(1));
            (encoded, cursor_offset)
        }
    }
}

/// Decodes completed argument words using the same lexer as completion.
pub(super) fn preceding_words(input: &str, cursor: usize) -> Vec<String> {
    let cursor = clamp_cursor(input, cursor);
    let prefix = &input[..cursor];
    let Some(start) = raw_initial_slash_start(prefix) else {
        return Vec::new();
    };
    let Some(command) = next_word(prefix, start, WordMode::Tolerant).ok().flatten() else {
        return Vec::new();
    };
    let mut from = command.span.end;
    let mut words = Vec::new();
    while let Some(word) = next_word(prefix, from, WordMode::Tolerant).ok().flatten() {
        from = word.span.end;
        if word.span.end == cursor || word.ambiguity_start.is_some() {
            break;
        }
        words.push(word.decoded.into_owned());
    }
    words
}


fn complete_input_inner(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    sources: &[SegmentedSource<'_>],
    raw_syntax: &[&CommandRawSyntaxSource],
    include_syntax: bool,
) -> Option<CompletionOutcome> {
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
        return complete_command(
            input,
            cursor,
            command_word.span.start,
            command_prefix,
            commands,
            include_syntax,
        );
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
    let active_quote = active.as_ref().map_or(CommandLexQuote::None, |token| {
        if token.range.start <= cursor {
            active_quote_style(&input[token.range.start..cursor])
        } else {
            CommandLexQuote::None
        }
    });
    let input_before_slot = &input[..slot_start];
    let prefix_value = active.as_ref().map_or("", |token| token.prefix.as_ref());

    let mut candidates: Vec<CompletionCandidate> = Vec::new();
    let mut intermediate_candidates = Vec::new();
    let mut candidate_syntax: Option<Vec<Option<CommandSyntax>>> =
        include_syntax.then(Vec::new);
    let mut replacement_range: Option<Range<usize>> = None;
    let mut slot_range: Option<Range<usize>> = None;
    let mut slot_range_is_list = false;
    let mut has_viable_match = false;
    let mut hint_words: Option<Vec<String>> = None;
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
        let options_unlocked = leading_selectors_matched(alternative, positional_words.as_ref());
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
        if !states.is_empty() && hint_words.is_none() {
            hint_words = Some(
                positional_words
                    .iter()
                    .map(|word| word.decoded.as_ref().to_string())
                    .collect(),
            );
        }

        if let Some(pending) = option_value_slot.filter(|_| options_unlocked) {
            let option = &alternative.options[pending.option_index];
            if let CommandOptionArity::Value {
                kind,
                candidate_source,
            } = &option.arity
            {
                has_viable_match = true;
                let argument = super::CommandArgSpec {
                    name: option.name.clone(),
                    syntax_label: None,
                    kind: kind.clone(),
                    cardinality: CommandArgCardinality::Required,
                    candidate_source: candidate_source.clone(),
                    raw_syntax: None,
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
                    &mut candidate_syntax,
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
                    let (insert_text, cursor_offset) = if let Some(slot) = &list_slot {
                        (
                            encode_list_item(
                                &logical.value,
                                slot.quote_before,
                                slot.completion_quote_after(),
                            ),
                            None,
                        )
                    } else if logical.path_value {
                        encode_path_candidate(
                            &logical.value,
                            active_quote,
                            logical.intermediate,
                            true,
                        )
                    } else {
                        (encode_option_value(&logical.value).into_owned(), None)
                    };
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
                                && existing.cursor_offset == cursor_offset
                                && *existing_intermediate == logical.intermediate
                        })
                    {
                        continue;
                    }
                    let label = logical.label.into_owned();
                    let label_syntax = (include_syntax && logical.static_candidate)
                        .then(|| fixed_token_syntax(&label));
                    push_completed_candidate(
                        &mut candidates,
                        &mut intermediate_candidates,
                        &mut candidate_syntax,
                        CompletionCandidate {
                            insert_text,
                            label,
                            description: logical.description.into_owned(),
                            trailing_space,
                            cursor_offset,
                        },
                        logical.intermediate,
                        label_syntax,
                    );
                }
            }
        }

        if option_name_slot && options_unlocked {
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
                &mut candidate_syntax,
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
                    let (label, label_syntax) = if include_syntax {
                        let syntax = option_label_syntax(&insert_text);
                        (syntax.text.clone(), Some(syntax))
                    } else {
                        (insert_text.clone(), None)
                    };
                    push_completed_candidate(
                        &mut candidates,
                        &mut intermediate_candidates,
                        &mut candidate_syntax,
                        CompletionCandidate {
                            label,
                            insert_text,
                            description: option.description.clone(),
                            trailing_space,
                            cursor_offset: None,
                        },
                        false,
                        label_syntax,
                    );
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

            if let Some(raw_syntax_spec) = &argument.raw_syntax {
                let after_arguments = word_index
                    .checked_sub(1)
                    .and_then(|index| positional_words.get(index))
                    .map_or(arguments_start, |word| word.span.end);
                if let Some(key_value) = raw_syntax_key_value(
                    input,
                    after_arguments,
                    spec,
                    alternative_index,
                    &raw_syntax_spec.key_argument,
                ) {
                    if let Some(source) = raw_syntax
                        .iter()
                        .copied()
                        .find(|source| source.key == raw_syntax_spec.source_key.as_str())
                    {
                        if let Some(entry) = source
                            .entries
                            .iter()
                            .find(|entry| entry.key.as_str() == key_value.as_str())
                        {
                            if let Some((range, suggestions)) = raw_syntax_completion(
                                input,
                                cursor,
                                after_arguments,
                                &entry.syntax,
                                &entry.configured_keys,
                            ) {
                                if claim_slot_range(
                                    &range,
                                    None,
                                    &mut slot_range,
                                    &mut slot_range_is_list,
                                    &mut candidates,
                                    &mut intermediate_candidates,
                                    &mut candidate_syntax,
                                    &mut replacement_range,
                                ) {
                                    if replacement_range.is_none() {
                                        replacement_range = Some(range.clone());
                                    }
                                    for suggestion in suggestions {
                                        if candidates.iter().any(|existing| {
                                            existing.insert_text == suggestion.insert_text
                                                && existing.cursor_offset
                                                    == suggestion.cursor_offset
                                        }) {
                                            continue;
                                        }
                                        push_completed_candidate(
                                            &mut candidates,
                                            &mut intermediate_candidates,
                                            &mut candidate_syntax,
                                            suggestion,
                                            false,
                                            None,
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                continue;
            }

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
                &mut candidate_syntax,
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
                let (insert_text, cursor_offset) = if let Some(slot) = &list_slot {
                    (
                        encode_list_item(
                            &logical.value,
                            slot.quote_before,
                            slot.completion_quote_after(),
                        ),
                        None,
                    )
                } else if logical.path_value {
                    encode_path_candidate(
                        &logical.value,
                        active_quote,
                        logical.intermediate,
                        !alternative.options.is_empty(),
                    )
                } else if alternative.options.is_empty() {
                    (encode_word(&logical.value).into_owned(), None)
                } else {
                    (encode_option_value(&logical.value).into_owned(), None)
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
                            && existing.cursor_offset == cursor_offset
                            && *existing_intermediate == logical.intermediate
                    })
                {
                    continue;
                }
                let (label, label_syntax) = if logical.static_candidate {
                    let positional_prefix: Vec<&str> = positional_words
                        .iter()
                        .take(word_index)
                        .map(|word| word.decoded.as_ref())
                        .collect();
                    let syntax =
                        compact_branch_label_syntax(spec, &positional_prefix, logical.value.as_ref())
                            .unwrap_or_else(|| fixed_token_syntax(logical.value.as_ref()));
                    if include_syntax {
                        (syntax.text.clone(), Some(syntax))
                    } else {
                        (syntax.text, None)
                    }
                } else {
                    (logical.label.into_owned(), None)
                };
                push_completed_candidate(
                    &mut candidates,
                    &mut intermediate_candidates,
                    &mut candidate_syntax,
                    CompletionCandidate {
                        insert_text,
                        label,
                        description: logical.description.into_owned(),
                        trailing_space,
                        cursor_offset,
                    },
                    logical.intermediate,
                    label_syntax,
                );
            }
        }
    }
    if !has_viable_match {
        return None;
    }
    let matched_words: Vec<&str> = hint_words
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(String::as_str)
        .collect();
    let hint_syntax = compact_hint_syntax(spec, command_prefix, &matched_words);
    let hint = format!("{} — {}", hint_syntax.text, spec.summary);
    let result = CompletionResult {
        candidates,
        hint,
        replace_range: replacement_range.map(|range| (range.start, range.end)),
    };
    let syntax = include_syntax.then(|| {
        let candidate_labels = candidate_syntax.expect("candidate syntax buffer was allocated");
        debug_assert_eq!(candidate_labels.len(), result.candidates.len());
        CompletionSyntax {
            candidate_labels,
            hint: CommandSyntax {
                text: result.hint.clone(),
                spans: hint_syntax.spans,
            },
        }
    });
    Some(CompletionOutcome { result, syntax })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RawScanKind {
    Bare,
    String { quote: char, closed: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RawScanToken {
    kind: RawScanKind,
    start: usize,
    end: usize,
}

struct RawSuggestion {
    insert_text: String,
    label: String,
    description: String,
    cursor_offset: Option<usize>,
}


fn raw_syntax_key_value(
    input: &str,
    after_arguments: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    key_argument: &str,
) -> Option<String> {
    let prefix = input.get(..after_arguments)?;
    let parsed = parser::parse_prefix_for_completion(prefix, spec)?;
    if parsed.alternative_index != alternative_index {
        return None;
    }
    let mut values = parsed
        .arguments
        .iter()
        .filter(|argument| argument.name == key_argument);
    let value = values.next()?.value.clone();
    if values.next().is_some() {
        return None;
    }
    Some(value)
}


fn raw_choice_display_safe(choice: &str) -> bool {
    !choice
        .chars()
        .any(|character| character.is_control() || is_line_terminator(character))
}

fn enum_description(choice: &str) -> String {
    if choice.is_empty() {
        "Empty string choice".to_string()
    } else {
        format!("Allowed value: {choice}")
    }
}

fn encode_toml_basic_string_content(value: &str) -> Option<String> {
    let mut encoded = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => encoded.push_str("\\\\"),
            '"' => encoded.push_str("\\\""),
            '\u{8}' => encoded.push_str("\\b"),
            '\t' => encoded.push_str("\\t"),
            '\n' => encoded.push_str("\\n"),
            '\u{c}' => encoded.push_str("\\f"),
            '\r' => encoded.push_str("\\r"),
            character if character.is_control() || is_line_terminator(character) => {
                return None;
            }
            character => encoded.push(character),
        }
    }
    Some(encoded)
}

fn encode_toml_single_quoted_content(value: &str) -> Option<String> {
    if value
        .chars()
        .any(|character| character == '\'' || character.is_control() || is_line_terminator(character))
    {
        return None;
    }
    Some(value.to_string())
}

fn quote_toml_choice(value: &str) -> Option<String> {
    encode_toml_basic_string_content(value).map(|content| format!("\"{content}\""))
}

fn decode_toml_basic_prefix(raw: &str) -> Option<String> {
    let mut decoded = String::with_capacity(raw.len());
    let mut characters = raw.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            decoded.push(character);
            continue;
        }
        match characters.next()? {
            '"' => decoded.push('"'),
            '\\' => decoded.push('\\'),
            'b' => decoded.push('\u{8}'),
            't' => decoded.push('\t'),
            'n' => decoded.push('\n'),
            'f' => decoded.push('\u{c}'),
            'r' => decoded.push('\r'),
            kind @ ('u' | 'U') => {
                let digits = if kind == 'u' { 4 } else { 8 };
                let mut value = 0u32;
                for _ in 0..digits {
                    value = value.checked_mul(16)?.checked_add(characters.next()?.to_digit(16)?)?;
                }
                decoded.push(char::from_u32(value)?);
            }
            _ => return None,
        }
    }
    Some(decoded)
}

fn push_bool_suggestions(prefix: &str, out: &mut Vec<RawSuggestion>) {
    for (value, description) in [("true", "Boolean true"), ("false", "Boolean false")] {
        if value.starts_with(prefix) {
            out.push(RawSuggestion {
                insert_text: value.to_string(),
                label: value.to_string(),
                description: description.to_string(),
                cursor_offset: None,
            });
        }
    }
}

fn push_string_pair_suggestions(out: &mut Vec<RawSuggestion>) {
    out.push(RawSuggestion {
        insert_text: "\"\"".to_string(),
        label: "\"\"".to_string(),
        description: "Quoted string value".to_string(),
        cursor_offset: Some(1),
    });
}

fn push_quoted_enum_suggestions(
    choices: &[&'static str],
    prefix: &str,
    out: &mut Vec<RawSuggestion>,
) {
    for &choice in choices {
        if !choice.starts_with(prefix) || !raw_choice_display_safe(choice) {
            continue;
        }
        let Some(quoted) = quote_toml_choice(choice) else {
            continue;
        };
        out.push(RawSuggestion {
            insert_text: quoted.clone(),
            label: quoted,
            description: enum_description(choice),
            cursor_offset: None,
        });
    }
}

fn push_quoted_dynamic_suggestions(
    values: &[CommandCandidateValue],
    prefix: &str,
    out: &mut Vec<RawSuggestion>,
) {
    for candidate in values {
        if !candidate.value.starts_with(prefix) || !raw_choice_display_safe(&candidate.value) {
            continue;
        }
        let Some(quoted) = quote_toml_choice(&candidate.value) else {
            continue;
        };
        let cursor_offset = is_directory_path_value(&candidate.value)
            .then(|| quoted.len().saturating_sub(1));
        let label = if candidate.label.trim().is_empty() {
            quoted.clone()
        } else {
            safe_display_text(&candidate.label).into_owned()
        };
        let description = if candidate.description.trim().is_empty() {
            "Suggested value".to_string()
        } else {
            safe_display_text(&candidate.description).into_owned()
        };
        out.push(RawSuggestion {
            insert_text: quoted,
            label,
            description,
            cursor_offset,
        });
    }
}


fn raw_atom_suggestions(
    text: &str,
    cursor_rel: usize,
    token: &RawScanToken,
    syntax: RawSyntax,
    out: &mut Vec<RawSuggestion>,
) -> Option<Range<usize>> {
    match &token.kind {
        RawScanKind::Bare => {
            let range = token.start..token.end;
            let prefix_end = cursor_rel.min(token.end);
            let prefix = text.get(token.start..prefix_end)?;
            match syntax {
                RawSyntax::Bool => push_bool_suggestions(prefix, out),
                RawSyntax::Enum(choices) => push_quoted_enum_suggestions(choices, prefix, out),
                RawSyntax::DynamicString { values, .. } => {
                    push_quoted_dynamic_suggestions(&values, prefix, out)
                }
                RawSyntax::String => {}
                _ => {}
            }
            (!out.is_empty()).then_some(range)
        }
        RawScanKind::String { quote, closed } => {
            let quote = *quote;
            let closed = *closed;
            let inner_start = token.start + 1;
            let inner_end = if closed {
                token.end.checked_sub(1)?
            } else {
                token.end
            };
            if inner_start > inner_end {
                return None;
            }
            let prefix_end = cursor_rel.min(inner_end);
            let raw_prefix = text.get(inner_start..prefix_end)?;
            match syntax {
                RawSyntax::String => {
                    if !closed && inner_start == inner_end {
                        let insert_text = format!("{quote}{quote}");
                        out.push(RawSuggestion {
                            insert_text: insert_text.clone(),
                            label: insert_text,
                            description: "Quoted string value".to_string(),
                            cursor_offset: Some(quote.len_utf8()),
                        });
                        Some(token.start..token.end)
                    } else {
                        None
                    }
                }
                RawSyntax::Enum(choices) => {
                    let prefix = if quote == '"' {
                        decode_toml_basic_prefix(raw_prefix)?
                    } else {
                        raw_prefix.to_string()
                    };
                    for &choice in choices {
                        if !choice.starts_with(&prefix) || !raw_choice_display_safe(choice) {
                            continue;
                        }
                        let content = if quote == '"' {
                            encode_toml_basic_string_content(choice)
                        } else {
                            encode_toml_single_quoted_content(choice)
                        };
                        let Some(content) = content else {
                            continue;
                        };
                        let Some(label) = quote_toml_choice(choice) else {
                            continue;
                        };
                        let insert_text = if closed {
                            content
                        } else {
                            format!("{content}{quote}")
                        };
                        out.push(RawSuggestion {
                            insert_text,
                            label,
                            description: enum_description(choice),
                            cursor_offset: None,
                        });
                    }
                    if out.is_empty() {
                        return None;
                    }
                    Some(inner_start..inner_end)
                }
                RawSyntax::DynamicString { values, .. } => {
                    let prefix = if quote == '"' {
                        decode_toml_basic_prefix(raw_prefix)?
                    } else {
                        raw_prefix.to_string()
                    };
                    for candidate in &values {
                        if !candidate.value.starts_with(&prefix)
                            || !raw_choice_display_safe(&candidate.value)
                        {
                            continue;
                        }
                        let content = if quote == '"' {
                            encode_toml_basic_string_content(&candidate.value)
                        } else {
                            encode_toml_single_quoted_content(&candidate.value)
                        };
                        let Some(content) = content else {
                            continue;
                        };
                        let Some(fallback_label) = quote_toml_choice(&candidate.value) else {
                            continue;
                        };
                        let label = if candidate.label.trim().is_empty() {
                            fallback_label
                        } else {
                            safe_display_text(&candidate.label).into_owned()
                        };
                        let description = if candidate.description.trim().is_empty() {
                            "Suggested value".to_string()
                        } else {
                            safe_display_text(&candidate.description).into_owned()
                        };
                        let (insert_text, cursor_offset) = if closed {
                            let offset = is_directory_path_value(&candidate.value)
                                .then_some(content.len());
                            (content, offset)
                        } else {
                            let offset = is_directory_path_value(&candidate.value)
                                .then_some(content.len());
                            (format!("{content}{quote}"), offset)
                        };
                        out.push(RawSuggestion {
                            insert_text,
                            label,
                            description,
                            cursor_offset,
                        });
                    }
                    if out.is_empty() {
                        if !closed && inner_start == inner_end {
                            let insert_text = format!("{quote}{quote}");
                            out.push(RawSuggestion {
                                insert_text: insert_text.clone(),
                                label: insert_text,
                                description: "Quoted string value".to_string(),
                                cursor_offset: Some(quote.len_utf8()),
                            });
                            return Some(token.start..token.end);
                        }
                        return None;
                    }
                    Some(inner_start..inner_end)
                }
                _ => None,
            }
        }
    }
}

fn raw_syntax_completion(
    input: &str,
    cursor: usize,
    region_start: usize,
    syntax: &RawSyntax,
    configured_keys: &[String],
) -> Option<(Range<usize>, Vec<CompletionCandidate>)> {
    raw_completion::complete(input, cursor, region_start, syntax, configured_keys)
}

fn leading_selectors_matched(
    alternative: &CommandAlternative,
    positional_words: &[Word<'_>],
) -> bool {
    super::usage::leading_required_fixed_arguments(alternative)
        .iter()
        .enumerate()
        .all(|(index, argument)| {
            positional_words
                .get(index)
                .is_some_and(|word| parser::matches_kind(&argument.kind, word.decoded.as_ref()))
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
    include_syntax: bool,
) -> Option<CompletionOutcome> {
    let replace_range = full_token_range(input, cursor, token_start);
    let mut candidates = Vec::new();
    let mut intermediate_candidates = Vec::new();
    let mut candidate_syntax: Option<Vec<Option<CommandSyntax>>> =
        include_syntax.then(Vec::new);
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
            exact_spec = Some((spec, matched_name));
        }
        let (label, label_syntax) = if include_syntax {
            let syntax = compact_usage_syntax(spec, matched_name);
            (syntax.text.clone(), Some(syntax))
        } else {
            (compact_usage_syntax(spec, matched_name).text, None)
        };
        push_completed_candidate(
            &mut candidates,
            &mut intermediate_candidates,
            &mut candidate_syntax,
            CompletionCandidate {
                insert_text,
                label,
                description: spec.summary.clone(),
                trailing_space,
                cursor_offset: None,
            },
            false,
            label_syntax,
        );
    }

    if candidates.len() == 1
        && exact_spec.is_some_and(|(spec, _)| !grammar_accepts_arguments(spec))
    {
        let (spec, spelling) = exact_spec.expect("exact command spec was checked");
        let hint_syntax = compact_hint_syntax(spec, spelling, &[]);
        let hint = format!("{} — {}", hint_syntax.text, spec.summary);
        let syntax = include_syntax.then(|| CompletionSyntax {
            candidate_labels: Vec::new(),
            hint: CommandSyntax {
                text: hint.clone(),
                spans: hint_syntax.spans,
            },
        });
        return Some(CompletionOutcome {
            result: CompletionResult {
                candidates: Vec::new(),
                hint,
                replace_range: None,
            },
            syntax,
        });
    }

    let replacement_range = (!candidates.is_empty())
        .then_some((replace_range.start, replace_range.end));
    let hint = "Command completion".to_string();
    let syntax = include_syntax.then(|| CompletionSyntax {
        candidate_labels: candidate_syntax.expect("candidate syntax buffer was allocated"),
        hint: CommandSyntax {
            text: hint.clone(),
            spans: Vec::new(),
        },
    });
    Some(CompletionOutcome {
        result: CompletionResult {
            candidates,
            hint,
            replace_range: replacement_range,
        },
        syntax,
    })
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
fn push_completed_candidate(
    candidates: &mut Vec<CompletionCandidate>,
    intermediate_candidates: &mut Vec<bool>,
    candidate_syntax: &mut Option<Vec<Option<CommandSyntax>>>,
    candidate: CompletionCandidate,
    intermediate: bool,
    syntax: Option<CommandSyntax>,
) {
    if let Some(labels) = candidate_syntax.as_mut() {
        labels.push(syntax);
    }
    candidates.push(candidate);
    intermediate_candidates.push(intermediate);
}

fn claim_slot_range(
    range: &Range<usize>,
    list_slot: Option<(&ListSlot<'_>, char)>,
    slot_range: &mut Option<Range<usize>>,
    slot_range_is_list: &mut bool,
    candidates: &mut Vec<CompletionCandidate>,
    intermediate_candidates: &mut Vec<bool>,
    candidate_syntax: &mut Option<Vec<Option<CommandSyntax>>>,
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
            if let Some(labels) = candidate_syntax.as_mut() {
                labels.clear();
            }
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
    static_candidate: bool,
    path_value: bool,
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
                    let mut label = super::completion_id_label(&session.id.0, title);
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
                            static_candidate: false,
                            path_value: false,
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
                let path_value = is_fs_path_context_key(key);
                for candidate in values {
                    if candidate.value.starts_with(prefix) {
                        let intermediate = path_value && is_directory_path_value(&candidate.value);
                        push_provider_candidate(
                            &mut candidates,
                            LogicalCandidate {
                                value: Cow::Borrowed(&candidate.value),
                                label: Cow::Borrowed(&candidate.label),
                                description: Cow::Borrowed(&candidate.description),
                                intermediate,
                                static_candidate: false,
                                path_value,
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
                label: if intermediate || leaf.label.is_empty() {
                    safe_segment_label(value)
                } else {
                    safe_segment_label(&leaf.label)
                },
                description: Cow::Borrowed(description),
                intermediate,
                static_candidate: false,
                path_value: false,
            },
            kind,
        );
    }
}

fn safe_segment_label(value: &str) -> Cow<'_, str> {
    let Some((first, _)) = value.char_indices().find(|(_, ch)| ch.is_control() || is_line_terminator(*ch)) else {
        return Cow::Borrowed(value);
    };
    let mut label = String::with_capacity(value.len());
    label.push_str(&value[..first]);
    for ch in value[first..].chars() {
        if ch.is_control() || is_line_terminator(ch) {
            label.extend(ch.escape_default());
        } else {
            label.push(ch);
        }
    }
    Cow::Owned(label)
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
        static_candidate: true,
        path_value: false,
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

fn single_token_syntax(text: &str, role: CommandSyntaxRole) -> CommandSyntax {
    let spans = if text.is_empty() {
        Vec::new()
    } else {
        vec![CommandSyntaxSpan {
            range: 0..text.len(),
            role,
        }]
    };
    CommandSyntax {
        text: text.to_string(),
        spans,
    }
}

fn fixed_token_syntax(text: &str) -> CommandSyntax {
    single_token_syntax(text, CommandSyntaxRole::Fixed)
}

fn option_label_syntax(spelling: &str) -> CommandSyntax {
    single_token_syntax(spelling, CommandSyntaxRole::Option)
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

pub(super) fn clamp_cursor(input: &str, cursor: usize) -> usize {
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

#[cfg(test)]
mod segmented_label_tests {
    use super::*;
    use super::super::SegmentBoundary;

    // Spec: PROTO-API-08
    #[test]
    fn intermediate_label_uses_only_the_safe_prefix() {
        let leaves = [SegmentedCandidate {
            value: "root.manual\u{1b}.field".to_string(),
            boundaries: vec![SegmentBoundary { end: "root.manual\u{1b}.".len(), description: "browse nested settings" }],
            label: "field".to_string(),
            description: "setting".to_string(),
        }];
        let mut candidates = Vec::new();
        append_segmented_candidates(&mut candidates, &leaves, &CommandArgKind::Token, "root.");
        assert_eq!(candidates[0].label, r"root.manual\u{1b}.");
        assert_eq!(candidates[0].value, "root.manual\u{1b}.");
        assert_eq!(safe_segment_label("x\u{2028}\u{1b}").as_ref(), r"x\u{2028}\u{1b}");
    }

    // Spec: PROTO-API-08
    #[test]
    fn intermediate_label_never_includes_descendant_segments() {
        let leaves = [SegmentedCandidate {
            value: "root.child.leaf".to_string(),
            boundaries: vec![SegmentBoundary { end: "root.child.".len(), description: "browse nested settings" }],
            label: "root.child.leaf".to_string(),
            description: "setting".to_string(),
        }];
        let mut candidates = Vec::new();
        append_segmented_candidates(&mut candidates, &leaves, &CommandArgKind::Token, "root.");
        assert_eq!(candidates[0].label, "root.child.");
    }

    // Spec: PROTO-API-08
    #[test]
    fn command_completion_slot_handles_quotes_escapes_and_cursor_inside_quotes() {
        let slot = command_completion_slot(r#"/new -d "My Folder/sub""#, r#"/new -d "My Folder/sub"#.len())
            .expect("double-quoted slot");
        assert_eq!(slot.command_name, "/new");
        assert_eq!(slot.completed, vec!["-d"]);
        assert_eq!(slot.active_prefix, "My Folder/sub");
        assert_eq!(slot.active_quote, CommandLexQuote::Double);

        let slot = command_completion_slot(r"/new -d My\ Folder/sub", r"/new -d My\ Folder/sub".len())
            .expect("escaped unquoted slot");
        assert_eq!(slot.completed, vec!["-d"]);
        assert_eq!(slot.active_prefix, "My Folder/sub");
        assert_eq!(slot.active_quote, CommandLexQuote::None);

        let slot = command_completion_slot(r"/new -d 'C:\My Folder\'", r"/new -d 'C:\My Folder\".len())
            .expect("single-quoted windows slot");
        assert_eq!(slot.completed, vec!["-d"]);
        assert_eq!(slot.active_prefix, r"C:\My Folder\");
        assert_eq!(slot.active_quote, CommandLexQuote::Single);

        let slot = command_completion_slot(r"/new -d C:\\My\ Folder\\", r"/new -d C:\\My\ Folder\\".len())
            .expect("unquoted windows slot");
        assert_eq!(slot.completed, vec!["-d"]);
        assert_eq!(slot.active_prefix, r"C:\My Folder\");
        assert_eq!(slot.active_quote, CommandLexQuote::None);
    }

    // Spec: PROTO-API-08
    #[test]
    fn fs_path_completion_is_intermediate_quote_aware_and_supports_spaces_and_windows_backslashes() {
        use super::super::{CommandGrammar, CommandInputPolicy, CommandOptionSpec};

        let spec = CommandSpec {
            name: "/new".to_string(),
            aliases: Vec::new(),
            summary: "create a session".to_string(),
            grammar: CommandGrammar {
                alternatives: vec![CommandAlternative {
                    arguments: Vec::new(),
                    options: vec![CommandOptionSpec {
                        name: "dir".to_string(),
                        long: "dir".to_string(),
                        short: Some('d'),
                        description: "working directory".to_string(),
                        arity: CommandOptionArity::Value {
                            kind: CommandArgKind::Token,
                            candidate_source: Some(CommandCandidateSource::Context {
                                key: "fs.dirs".to_string(),
                            }),
                        },
                        repeatable: false,
                    }],
                    input_policy: None,
                }],
            },
            input_policy: CommandInputPolicy::default(),
        };

        let mut ctx = CommandCompletionContext::default();
        ctx.contextual_candidates.insert(
            "fs.dirs".to_string(),
            vec![
                CommandCandidateValue {
                    value: "Application Support/".to_string(),
                    label: "Application Support/".to_string(),
                    description: "Directory".to_string(),
                },
                CommandCandidateValue {
                    value: "-dash dir/".to_string(),
                    label: "-dash dir/".to_string(),
                    description: "Directory".to_string(),
                },
                CommandCandidateValue {
                    value: r"C:\Users\My Folder\".to_string(),
                    label: r"C:\Users\My Folder\".to_string(),
                    description: "Directory".to_string(),
                },
            ],
        );

        // Unquoted: backslash-escaped spaces, Windows `\\`, no trailing space, no closing quote.
        let unquoted = complete_input("/new -d ", "/new -d ".len(), std::slice::from_ref(&spec), &ctx)
            .expect("unquoted completion");
        let app = unquoted
            .candidates
            .iter()
            .find(|c| c.label == "Application Support/")
            .expect("space dir candidate");
        assert_eq!(app.insert_text, r"Application\ Support/");
        assert!(!app.trailing_space);
        assert_eq!(app.cursor_offset, None);

        let dash = unquoted
            .candidates
            .iter()
            .find(|c| c.label == "-dash dir/")
            .expect("leading dash dir candidate");
        assert_eq!(dash.insert_text, r"\-dash\ dir/");
        assert!(!dash.trailing_space);

        let win = unquoted
            .candidates
            .iter()
            .find(|c| c.label == r"C:\Users\My Folder\")
            .expect("windows dir candidate");
        assert_eq!(win.insert_text, r"C:\\Users\\My\ Folder\\");
        assert!(!win.trailing_space);
        assert_eq!(win.cursor_offset, None);

        // Single-quoted Windows path: literal `\` with cursor inside closing `'`, no trailing space.
        let single_input = r"/new -d 'C:\Use";
        let single = complete_input(single_input, single_input.len(), std::slice::from_ref(&spec), &ctx)
            .expect("single-quoted completion");
        assert_eq!(single.candidates.len(), 1);
        assert_eq!(single.candidates[0].insert_text, r"'C:\Users\My Folder\'");
        assert!(!single.candidates[0].trailing_space);
        assert_eq!(
            single.candidates[0].cursor_offset,
            Some(r"'C:\Users\My Folder\'".len() - 1)
        );

        // Double-quoted path: cursor stays before closing `"` and replaces whole quoted token on next level.
        let double_input = r#"/new -d "App"#;
        let double = complete_input(double_input, double_input.len(), std::slice::from_ref(&spec), &ctx)
            .expect("double-quoted completion");
        assert_eq!(double.candidates.len(), 1);
        assert_eq!(double.candidates[0].insert_text, "\"Application Support/\"");
        assert!(!double.candidates[0].trailing_space);
        assert_eq!(
            double.candidates[0].cursor_offset,
            Some("\"Application Support/\"".len() - 1)
        );

        // Continuing inside already-closed double quotes: cursor right before `"`.
        ctx.contextual_candidates.insert(
            "fs.dirs".to_string(),
            vec![CommandCandidateValue {
                value: "Application Support/Orca/".to_string(),
                label: "Application Support/Orca/".to_string(),
                description: "Directory".to_string(),
            }],
        );
        let nested_input = "/new -d \"Application Support/\"";
        let nested_cursor = nested_input.len() - 1;
        let nested = complete_input(nested_input, nested_cursor, std::slice::from_ref(&spec), &ctx)
            .expect("nested inside quotes");
        assert_eq!(nested.replace_range, Some((8, nested_input.len())));
        assert_eq!(nested.candidates.len(), 1);
        assert_eq!(nested.candidates[0].insert_text, "\"Application Support/Orca/\"");
        assert!(!nested.candidates[0].trailing_space);
        assert_eq!(
            nested.candidates[0].cursor_offset,
            Some("\"Application Support/Orca/\"".len() - 1)
        );
    }
}
