use super::lexer::{next_word, raw_initial_slash_start, Word, WordMode};
use std::borrow::Cow;
use super::{
    command_registry_error, CommandArgCardinality, CommandArgKind, CommandAlternative,
    CommandArgument, CommandByteSpan, CommandInvocation, CommandOptionArity,
    CommandOptionOccurrence, CommandOptionSpec, CommandSpec, CoreResult, RegistryInner,
    CommandNameClassification,
};
use std::collections::HashSet;

#[derive(Debug, Clone, Copy)]
pub(super) struct PendingOptionValue {
    pub(super) option_index: usize,
    pub(super) option_span: CommandByteSpan,
}

#[derive(Debug, Default)]
pub(super) struct OptionScan {
    pub(super) positional_indices: Vec<usize>,
    pub(super) occurrences: Vec<CommandOptionOccurrence>,
    pub(super) issue_spans: Vec<CommandByteSpan>,
    pub(super) removed_spans: Vec<CommandByteSpan>,
    pub(super) options_ended: bool,
    pub(super) pending_value: Option<PendingOptionValue>,
}

#[derive(Debug)]
enum OptionToken {
    Positional,
    Terminator,
    Declared(usize),
    Invalid,
}

fn span(word: &Word<'_>) -> CommandByteSpan {
    CommandByteSpan {
        start: word.span.start,
        end: word.span.end,
    }
}

fn option_token(raw: &str, options: &[CommandOptionSpec]) -> OptionToken {
    if raw == "--" {
        return OptionToken::Terminator;
    }
    if let Some(long) = raw.strip_prefix("--") {
        if long.is_empty() || !long.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
        }) {
            return OptionToken::Invalid;
        }
        return options
            .iter()
            .position(|option| option.long == long)
            .map_or(OptionToken::Invalid, OptionToken::Declared);
    }
    let Some(short) = raw.strip_prefix('-') else {
        return OptionToken::Positional;
    };
    if short.is_empty() || short.as_bytes()[0].is_ascii_digit() {
        return OptionToken::Positional;
    }
    let mut characters = short.chars();
    let Some(character) = characters.next() else {
        return OptionToken::Positional;
    };
    if !character.is_ascii_alphanumeric() {
        return OptionToken::Positional;
    }
    if characters.next().is_some() {
        return OptionToken::Invalid;
    }
    options
        .iter()
        .position(|option| option.short == Some(character))
        .map_or(OptionToken::Invalid, OptionToken::Declared)
}

pub(super) fn scan_option_words(
    input: &str,
    words: &[Word<'_>],
    options: &[CommandOptionSpec],
) -> OptionScan {
    let mut scan = OptionScan::default();
    if options.is_empty() {
        return scan;
    }

    let mut seen = HashSet::new();
    let mut positional_count = 0;
    let mut index = 0;
    while index < words.len() {
        let word = &words[index];
        let token = if scan.options_ended {
            OptionToken::Positional
        } else {
            option_token(&input[word.span.clone()], options)
        };
        match token {
            OptionToken::Terminator => {
                scan.options_ended = true;
                scan.removed_spans.push(span(word));
            }
            OptionToken::Declared(option_index) => {
                let option = &options[option_index];
                let option_span = span(word);
                scan.removed_spans.push(option_span);
                if !option.repeatable && !seen.insert(option.name.as_str()) {
                    scan.issue_spans.push(option_span);
                }
                match &option.arity {
                    CommandOptionArity::Flag => scan.occurrences.push(CommandOptionOccurrence {
                        name: option.name.clone(),
                        value: None,
                        option_span,
                        value_span: None,
                        preceding_positional_count: positional_count,
                    }),
                    CommandOptionArity::Value { kind, .. } => {
                        match words.get(index + 1) {
                            Some(value_word)
                                if matches!(
                                    option_token(&input[value_word.span.clone()], options),
                                    OptionToken::Positional
                                ) =>
                            {
                                let value_span = span(value_word);
                                scan.removed_spans.push(value_span);
                                if value_word.ambiguity_start.is_some()
                                    || !matches_kind(kind, value_word.decoded.as_ref())
                                {
                                    scan.issue_spans.push(value_span);
                                }
                                scan.occurrences.push(CommandOptionOccurrence {
                                    name: option.name.clone(),
                                    value: Some(value_word.decoded.to_string()),
                                    option_span,
                                    value_span: Some(value_span),
                                    preceding_positional_count: positional_count,
                                });
                                index += 1;
                            }
                            Some(_) => {
                                scan.issue_spans.push(option_span);
                                scan.occurrences.push(CommandOptionOccurrence {
                                    name: option.name.clone(),
                                    value: None,
                                    option_span,
                                    value_span: None,
                                    preceding_positional_count: positional_count,
                                });
                            }
                            None => {
                                scan.issue_spans.push(option_span);
                                scan.pending_value = Some(PendingOptionValue {
                                    option_index,
                                    option_span,
                                });
                                scan.occurrences.push(CommandOptionOccurrence {
                                    name: option.name.clone(),
                                    value: None,
                                    option_span,
                                    value_span: None,
                                    preceding_positional_count: positional_count,
                                });
                            }
                        }
                    }
                }
            }
            OptionToken::Invalid => {
                let issue = span(word);
                scan.issue_spans.push(issue);
                scan.positional_indices.push(index);
                positional_count += 1;
            }
            OptionToken::Positional => {
                scan.positional_indices.push(index);
                positional_count += 1;
            }
        }
        index += 1;
    }
    scan
}

struct ParseInput<'a> {
    words: Option<Vec<Word<'a>>>,
    scan: OptionScan,
}

impl<'a> ParseInput<'a> {
    fn for_alternative(
        input: &'a str,
        arguments_start: usize,
        alternative: &CommandAlternative,
    ) -> Self {
        if alternative.options.is_empty() {
            return Self {
                words: None,
                scan: OptionScan::default(),
            };
        }
        let mut words = Vec::new();
        let mut cursor = arguments_start;
        while let Some(word) = next_word(input, cursor, WordMode::Tolerant)
            .ok()
            .flatten()
        {
            cursor = word.span.end;
            words.push(word);
        }
        let scan = scan_option_words(input, &words, &alternative.options);
        Self {
            words: Some(words),
            scan,
        }
    }

    fn next_word(
        &self,
        input: &'a str,
        from: usize,
        mode: WordMode,
    ) -> Result<Option<Word<'a>>, super::lexer::LexError> {
        let Some(words) = &self.words else {
            return next_word(input, from, mode);
        };
        for index in &self.scan.positional_indices {
            let word = &words[*index];
            if word.span.start < from {
                continue;
            }
            if mode == WordMode::Strict && word.ambiguity_start.is_some() {
                return Err(super::lexer::LexError::InvalidBoundary);
            }
            return Ok(Some(word.clone()));
        }
        Ok(None)
    }

    fn has_removed_between(&self, start: usize, end: usize) -> bool {
        self.scan
            .removed_spans
            .iter()
            .any(|span| span.start >= start && span.end <= end)
    }
}
fn valid_long_option(long: &str) -> bool {
    let mut bytes = long.bytes();
    bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}
fn valid_description(description: &str) -> bool {
    !description.trim().is_empty() && !description.chars().any(char::is_control)
}

fn validate_fixed_kind(kind: &CommandArgKind) -> Result<(), &'static str> {
    match kind {
        CommandArgKind::Literal {
            value,
            description,
        } => {
            if value.is_empty() {
                return Err("literal values must be non-empty");
            }
            if !valid_description(description) {
                return Err("literal descriptions must be non-empty and control-free");
            }
        }
        CommandArgKind::Choice { values } => {
            if values.is_empty() {
                return Err("choice values must be non-empty");
            }
            let mut unique_values = HashSet::with_capacity(values.len());
            for choice in values {
                if choice.value.is_empty() {
                    return Err("choice values must be non-empty");
                }
                if !valid_description(&choice.description) {
                    return Err("choice descriptions must be non-empty and control-free");
                }
                if !unique_values.insert(choice.value.as_str()) {
                    return Err("choice values must be unique");
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn validate_spec(spec: &CommandSpec) -> Result<(), &'static str> {
    if !valid_description(&spec.summary) {
        return Err("command summary must be non-empty and contain no control characters");
    }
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
            if let Some(label) = &argument.syntax_label {
                if matches!(
                    &argument.kind,
                    CommandArgKind::Literal { .. } | CommandArgKind::Choice { .. }
                ) {
                    return Err("fixed arguments cannot declare a syntax label");
                }
                if label.trim().is_empty()
                    || label
                        .chars()
                        .any(|character| character.is_control() || is_line_terminator(character))
                {
                    return Err(
                        "argument syntax labels must be non-empty, single-line, and control-free",
                    );
                }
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
            if let Some(raw_syntax) = &argument.raw_syntax {
                if !matches!(&argument.kind, CommandArgKind::RawRemainder) {
                    return Err("raw syntax completion requires a raw remainder argument");
                }
                if raw_syntax.source_key.trim().is_empty()
                    || raw_syntax.source_key.chars().any(char::is_control)
                    || raw_syntax.key_argument.trim().is_empty()
                    || raw_syntax.key_argument.chars().any(char::is_control)
                {
                    return Err("raw syntax completion requires a static source key and key argument");
                }
                if !alternative.arguments[..index].iter().any(|previous| {
                    previous.name == raw_syntax.key_argument
                        && !matches!(
                            &previous.kind,
                            CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
                        )
                }) {
                    return Err("raw syntax key argument must precede the raw remainder");
                }
            }
            validate_fixed_kind(&argument.kind)?;
        }
        let mut option_names = HashSet::with_capacity(alternative.options.len());
        let mut long_names = HashSet::with_capacity(alternative.options.len());
        let mut short_names = HashSet::with_capacity(alternative.options.len());
        for option in &alternative.options {
            if !valid_description(&option.description) {
                return Err("option descriptions must be non-empty and control-free");
            }
            if option.name.is_empty()
                || names.contains(option.name.as_str())
                || !option_names.insert(option.name.as_str())
            {
                return Err("option names must be non-empty, unique, and distinct from arguments");
            }
            if !valid_long_option(&option.long) || !long_names.insert(option.long.as_str()) {
                return Err("long option spellings must be valid and unique");
            }
            if let Some(short) = option.short {
                if !short.is_ascii_alphabetic() || !short_names.insert(short) {
                    return Err("short option spellings must be one ASCII letter and unique");
                }
            }
            if let CommandOptionArity::Value { kind, .. } = &option.arity {
                if matches!(
                    kind,
                    CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
                ) {
                    return Err("option values must be one token");
                }
                validate_fixed_kind(kind)?;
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
pub(super) struct ClassifiedCommandName<'a> {
    pub(super) decoded_name: Cow<'a, str>,
    pub(super) raw_span: CommandByteSpan,
    pub(super) ambiguous: bool,
}

pub(super) fn classify_command_name_word(input: &str) -> Option<ClassifiedCommandName<'_>> {
    let command_start = raw_initial_slash_start(input)?;
    let word = next_word(input, command_start, WordMode::Tolerant)
        .ok()
        .flatten()?;
    if !word.decoded.starts_with('/') {
        return None;
    }

    let (word, ambiguous) = if let Some(ambiguity_start) = word.ambiguity_start {
        (
            next_word(
                &input[..ambiguity_start],
                command_start,
                WordMode::Strict,
            )
            .ok()
            .flatten()?,
            true,
        )
    } else {
        (word, false)
    };

    Some(ClassifiedCommandName {
        decoded_name: word.decoded,
        raw_span: CommandByteSpan {
            start: word.span.start,
            end: word.span.end,
        },
        ambiguous,
    })
}

/// Classifies the first raw slash-command token without parsing its arguments.
///
/// Uses the shared tolerant command lexer. An unfinished quote or trailing escape returns only
/// the decoded prefix before that construct and marks the result ambiguous.
pub fn classify_command_name(input: &str) -> Option<CommandNameClassification> {
    let classified = classify_command_name_word(input)?;
    Some(CommandNameClassification {
        decoded_name: classified.decoded_name.into_owned(),
        raw_span: classified.raw_span,
        ambiguous: classified.ambiguous,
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
        options: parsed.options,
    })
}

pub(super) fn matching_alternative_index(
    input: &str,
    arguments_start: usize,
    spec: &CommandSpec,
) -> Option<usize> {
    if validate_spec(spec).is_err() || input.chars().any(is_line_terminator) {
        return None;
    }
    parse_alternatives(input, arguments_start, spec, false)
        .map(|parsed| parsed.alternative_index)
}

pub(super) struct ParsedCommand {
    pub(super) alternative_index: usize,
    pub(super) arguments: Vec<CommandArgument>,
    pub(super) options: Vec<CommandOptionOccurrence>,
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
        let token_input = ParseInput::for_alternative(input, arguments_start, alternative);
        let mut arguments = Some(Vec::new());
        if !match_sequence(
            input,
            &token_input,
            arguments_start,
            arguments_start,
            spec,
            alternative_index,
            alternative,
            0,
            allow_incomplete,
            &mut arguments,
        ) {
            continue;
        }

        let arguments = arguments.unwrap_or_default();
        let raw_start = raw_remainder_start(alternative, &arguments);
        if has_invalid_option_before_raw(&token_input, raw_start, allow_incomplete) {
            continue;
        }

        let options = token_input
            .scan
            .occurrences
            .into_iter()
            .filter(|option| {
                raw_start.map_or(true, |raw_start| option.option_span.start < raw_start)
            })
            .collect();
        return Some(ParsedCommand {
            alternative_index,
            arguments,
            options,
        });
    }
    None
}

fn raw_remainder_start(
    alternative: &CommandAlternative,
    arguments: &[CommandArgument],
) -> Option<usize> {
    let argument = alternative.arguments.last()?;
    if !matches!(argument.kind, CommandArgKind::RawRemainder) {
        return None;
    }
    arguments
        .iter()
        .find(|parsed| parsed.name == argument.name)
        .map(|parsed| parsed.raw_span.start)
}


fn has_invalid_option_before_raw(
    token_input: &ParseInput<'_>,
    raw_start: Option<usize>,
    allow_incomplete: bool,
) -> bool {
    let pending_span = token_input
        .scan
        .pending_value
        .map(|pending| pending.option_span);
    token_input.scan.issue_spans.iter().any(|issue| {
        if raw_start.is_some_and(|raw_start| issue.start >= raw_start) {
            return false;
        }
        !(allow_incomplete && pending_span == Some(*issue))
    })
}
pub(super) fn matches_kind(kind: &CommandArgKind, value: &str) -> bool {
    match kind {
        CommandArgKind::Token | CommandArgKind::SessionId => true,
        CommandArgKind::Literal { value: literal, .. } => value == literal,
        CommandArgKind::Choice { values } => {
            values.iter().any(|choice| choice.value == value)
        }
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
        CommandArgKind::Literal { value, .. } => value.starts_with(prefix),
        CommandArgKind::Choice { values } => {
            values.iter().any(|choice| choice.value.starts_with(prefix))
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
            if alternative_index == selected_alternative {
                return false;
            }
            let token_input =
                ParseInput::for_alternative(input_before_slot, arguments_start, alternative);
            reaches_literal_slot(
                spec,
                &token_input,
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
    token_input: &ParseInput<'_>,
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
    match token_input.next_word(input_before_slot, from, WordMode::Strict) {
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
                    token_input,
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
                    token_input,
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
                        token_input,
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
        CommandArgKind::Literal {
            value: literal, ..
        } => {
            if prefix {
                literal.starts_with(value)
            } else {
                literal == value
            }
        }
        CommandArgKind::Choice { values } => values.iter().any(|choice| {
            if prefix {
                choice.value.starts_with(value)
            } else {
                choice.value == value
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

fn input_exhausted(input: &str, token_input: &ParseInput<'_>, from: usize) -> bool {
    matches!(
        token_input.next_word(input, from, WordMode::Strict),
        Ok(None)
    )
}

fn match_sequence(
    input: &str,
    token_input: &ParseInput<'_>,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    argument_index: usize,
    allow_incomplete: bool,
    output: &mut Option<Vec<CommandArgument>>,
) -> bool {
    if argument_index == alternative.arguments.len() {
        return matches!(
            token_input.next_word(input, from, WordMode::Strict),
            Ok(None)
        );
    }

    let argument = &alternative.arguments[argument_index];
    match &argument.kind {
        CommandArgKind::FreeTextRemainder => {
            match free_text_argument(input, token_input, from, argument, output.is_some()) {
                Some((true, value)) => {
                    if let (Some(output), Some(value)) = (output.as_mut(), value) {
                        output.push(value);
                    }
                    true
                }
                Some((false, _)) => {
                    cardinality_allows_absent(argument.cardinality) || allow_incomplete
                }
                None => false,
            }
        }
        CommandArgKind::RawRemainder => {
            let separator_end = skip_separator(input, from);
            if separator_end > from && separator_end < input.len() {
                if has_invalid_option_before_raw(
                    token_input,
                    Some(separator_end),
                    allow_incomplete,
                ) {
                    return false;
                }
                if let Some(output) = output.as_mut() {
                    output.push(CommandArgument {
                        name: argument.name.clone(),
                        value: input[separator_end..].to_string(),
                        raw_span: CommandByteSpan {
                            start: separator_end,
                            end: input.len(),
                        },
                    });
                }
                true
            } else {
                cardinality_allows_absent(argument.cardinality) || allow_incomplete
            }
        }
        _ => match argument.cardinality {
            CommandArgCardinality::Required => {
                if let Some((value, end)) = match_one(
                    input,
                    token_input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    argument,
                    output.is_some(),
                ) {
                    if let (Some(output), Some(value)) = (output.as_mut(), value) {
                        output.push(value);
                    }
                    if match_sequence(
                        input,
                        token_input,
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
                    if let Some(output) = output.as_mut() {
                        output.pop();
                    }
                    false
                } else {
                    allow_incomplete && input_exhausted(input, token_input, from)
                }
            }
            CommandArgCardinality::Optional => {
                if let Some((value, end)) = match_one(
                    input,
                    token_input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    argument,
                    output.is_some(),
                ) {
                    if let (Some(output), Some(value)) = (output.as_mut(), value) {
                        output.push(value);
                    }
                    if match_sequence(
                        input,
                        token_input,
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
                    if let Some(output) = output.as_mut() {
                        output.pop();
                    }
                }
                match_sequence(
                    input,
                    token_input,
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
                    token_input,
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
    token_input: &ParseInput<'_>,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    argument_index: usize,
    allow_incomplete: bool,
    output: &mut Option<Vec<CommandArgument>>,
) -> bool {
    let argument = &alternative.arguments[argument_index];
    let minimum = if argument.cardinality == CommandArgCardinality::OneOrMore {
        1
    } else {
        0
    };
    let mut values = Vec::new();
    let mut end_offsets = vec![from];
    let mut matched_count = 0;
    let mut cursor = from;

    while let Some((value, end)) = match_one(
        input,
        token_input,
        arguments_start,
        cursor,
        spec,
        alternative_index,
        argument,
        output.is_some(),
    ) {
        if end <= cursor {
            break;
        }
        if let Some(value) = value {
            values.push(value);
        }
        end_offsets.push(end);
        matched_count += 1;
        cursor = end;
    }

    if matched_count < minimum {
        return allow_incomplete && input_exhausted(input, token_input, cursor);
    }

    for count in (minimum..=matched_count).rev() {
        let original_len = output.as_ref().map_or(0, Vec::len);
        if let Some(output) = output.as_mut() {
            output.extend(values[..count].iter().cloned());
        }
        if match_sequence(
            input,
            token_input,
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
        if let Some(output) = output.as_mut() {
            output.truncate(original_len);
        }
    }
    false
}
fn match_one(
    input: &str,
    token_input: &ParseInput<'_>,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    argument: &super::CommandArgSpec,
    capture_argument: bool,
) -> Option<(Option<CommandArgument>, usize)> {
    let word = token_input
        .next_word(input, from, WordMode::Strict)
        .ok()
        .flatten()?;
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
    let argument = capture_argument.then(|| argument_from_word(argument, word));
    Some((argument, end))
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
    token_input: &ParseInput<'_>,
    from: usize,
    argument: &super::CommandArgSpec,
    capture_argument: bool,
) -> Option<(bool, Option<CommandArgument>)> {
    let mut cursor = from;
    let mut first_start = None;
    let mut last_end = from;
    let mut value = capture_argument.then(String::new);
    loop {
        let word = match token_input.next_word(input, cursor, WordMode::Strict) {
            Ok(Some(word)) => word,
            Ok(None) => break,
            Err(_) => return None,
        };
        if first_start.is_some() {
            if let Some(value) = value.as_mut() {
                if token_input.has_removed_between(last_end, word.span.start) {
                    value.push(' ');
                } else {
                    value.push_str(&input[last_end..word.span.start]);
                }
            }
        } else {
            first_start = Some(word.span.start);
        }
        if let Some(value) = value.as_mut() {
            value.push_str(word.decoded.as_ref());
        }
        last_end = word.span.end;
        cursor = last_end;
    }

    let Some(start) = first_start else {
        return Some((false, None));
    };
    let argument = value.map(|value| CommandArgument {
        name: argument.name.clone(),
        value,
        raw_span: CommandByteSpan {
            start,
            end: last_end,
        },
    });
    Some((true, argument))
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
