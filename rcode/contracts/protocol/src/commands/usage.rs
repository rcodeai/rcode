//! Grammar-only command usage renderers and semantic syntax ranges.
//!
//! Spec: PROTO-API-08

use super::{
    CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative, CommandOptionArity,
    CommandOptionSpec, CommandSpec,
};

/// Generated command syntax text with local-only semantic roles.
///
/// Semantic styles are never serialized or sent over the wire.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSyntax {
    pub text: String,
    pub spans: Vec<CommandSyntaxSpan>,
}

/// One semantic byte range over [`CommandSyntax::text`].
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSyntaxSpan {
    pub range: std::ops::Range<usize>,
    pub role: CommandSyntaxRole,
}

/// Semantic role for one generated syntax token.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandSyntaxRole {
    Command,
    Fixed,
    Option,
    Parameter,
    Punctuation,
}

impl CommandSyntax {
    fn new() -> Self {
        Self {
            text: String::new(),
            spans: Vec::new(),
        }
    }

    fn push(&mut self, text: &str, role: CommandSyntaxRole) {
        if text.is_empty() {
            return;
        }
        let start = self.text.len();
        self.text.push_str(text);
        let end = self.text.len();
        self.spans.push(CommandSyntaxSpan {
            range: start..end,
            role,
        });
    }

    fn push_space(&mut self) {
        self.text.push(' ');
    }

    fn push_newline(&mut self) {
        self.text.push('\n');
    }

    fn append(&mut self, other: &CommandSyntax) {
        let offset = self.text.len();
        self.text.push_str(&other.text);
        self.spans.extend(other.spans.iter().map(|span| CommandSyntaxSpan {
            range: (span.range.start + offset)..(span.range.end + offset),
            role: span.role,
        }));
    }
}

impl CommandSpec {
    /// Complete grammar-derived usage: one line per ordered alternative, each starting
    /// with the canonical command name.
    ///
    /// Spec: PROTO-API-08
    pub fn usage(&self) -> String {
        self.usage_syntax().text
    }

    /// Complete grammar-derived usage with semantic byte ranges.
    ///
    /// Spec: PROTO-API-08
    pub fn usage_syntax(&self) -> CommandSyntax {
        self.usage_syntax_for_name(&self.name)
    }

    /// Complete usage rendered with the supplied visible command spelling.
    ///
    /// Spec: PROTO-API-08
    pub fn usage_syntax_for_name(&self, name: &str) -> CommandSyntax {
        let mut syntax = CommandSyntax::new();
        if self.grammar.alternatives.is_empty() {
            syntax.push(name, CommandSyntaxRole::Command);
            return syntax;
        }
        for (index, alternative) in self.grammar.alternatives.iter().enumerate() {
            if index > 0 {
                syntax.push_newline();
            }
            render_alternative(&mut syntax, name, alternative);
        }
        syntax
    }

    /// Complete usage rendered as plain text with the supplied visible command spelling.
    ///
    /// Spec: PROTO-API-08
    pub fn usage_for_name(&self, name: &str) -> String {
        self.usage_syntax_for_name(name).text
    }

    /// Compact grammar-derived usage for completion labels.
    ///
    /// Distinct first branches are grouped in declaration order without expanding every suffix.
    ///
    /// Spec: PROTO-API-08
    pub fn compact_usage(&self) -> String {
        self.compact_usage_syntax().text
    }

    /// Compact grammar-derived usage with semantic byte ranges.
    ///
    /// Spec: PROTO-API-08
    pub fn compact_usage_syntax(&self) -> CommandSyntax {
        self.compact_usage_syntax_for_name(&self.name)
    }

    /// Compact usage rendered with the supplied visible command spelling.
    ///
    /// Spec: PROTO-API-08
    pub fn compact_usage_syntax_for_name(&self, name: &str) -> CommandSyntax {
        compact_usage_syntax(self, name)
    }

    /// Compact usage as plain text with the supplied visible command spelling.
    ///
    /// Spec: PROTO-API-08
    pub fn compact_usage_for_name(&self, name: &str) -> String {
        self.compact_usage_syntax_for_name(name).text
    }
}

/// Renders the complete grouped `/help` listing for the supplied command descriptors.
///
/// Entries are ordered by canonical name. Multi-alternative commands render one group
/// heading with their visible name, aliases when applicable and summary, followed by
/// every full usage alternative on its own indented line, including bare empty forms.
/// Single-form commands retain one line.
///
/// Spec: PROTO-API-08
pub fn help_syntax(specs: &[CommandSpec]) -> CommandSyntax {
    let mut syntax = CommandSyntax::new();
    syntax.text.push_str("commands:");
    let mut ordered = specs.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.name.cmp(&right.name));
    for spec in ordered {
        syntax.push_newline();
        append_help_entry(&mut syntax, spec);
    }
    syntax
}

fn append_help_entry(syntax: &mut CommandSyntax, spec: &CommandSpec) {
    if spec.grammar.alternatives.len() > 1 {
        syntax.text.push_str("  ");
        syntax.push(&spec.name, CommandSyntaxRole::Command);
        push_help_aliases(syntax, spec);
        push_help_summary(syntax, spec);
        for alternative in &spec.grammar.alternatives {
            syntax.push_newline();
            syntax.text.push_str("    ");
            render_alternative(syntax, &spec.name, alternative);
        }
    } else {
        syntax.text.push_str("  ");
        let usage = spec.usage_syntax();
        syntax.append(&usage);
        push_help_aliases(syntax, spec);
        push_help_summary(syntax, spec);
    }
}

fn push_help_aliases(syntax: &mut CommandSyntax, spec: &CommandSpec) {
    if spec.aliases.is_empty() {
        return;
    }
    syntax.text.push_str(" (aliases: ");
    for (index, alias) in spec.aliases.iter().enumerate() {
        if index > 0 {
            syntax.text.push_str(", ");
        }
        syntax.push(alias, CommandSyntaxRole::Command);
    }
    syntax.text.push(')');
}

fn push_help_summary(syntax: &mut CommandSyntax, spec: &CommandSpec) {
    syntax.text.push_str(" — ");
    syntax.text.push_str(&spec.summary);
}

/// Renders compact command syntax for a matched or canonical visible command spelling.
///
/// Groups distinct first branches in declaration order without expanding every suffix:
/// `/session {sw|ls|rm}`, `/config [{show|status|set|unset|save|reload}]`.
///
/// Spec: PROTO-API-08
pub fn compact_usage_syntax(spec: &CommandSpec, name: &str) -> CommandSyntax {
    let mut syntax = CommandSyntax::new();
    if spec.grammar.alternatives.is_empty() {
        syntax.push(name, CommandSyntaxRole::Command);
        return syntax;
    }
    if spec.grammar.alternatives.len() == 1 {
        let alternative = &spec.grammar.alternatives[0];
        if leading_required_selectors_matched(alternative, &[]) {
            render_alternative(&mut syntax, name, alternative);
        } else {
            syntax.push(name, CommandSyntaxRole::Command);
            for argument in &alternative.arguments {
                syntax.push_space();
                render_argument(&mut syntax, argument);
            }
        }
        return syntax;
    }

    syntax.push(name, CommandSyntaxRole::Command);

    let mut options: Vec<CommandSyntax> = Vec::new();
    for alternative in &spec.grammar.alternatives {
        if !leading_required_selectors_matched(alternative, &[]) {
            continue;
        }
        for option in &alternative.options {
            let mut rendered = CommandSyntax::new();
            render_option(&mut rendered, option);
            push_unique_syntax(&mut options, rendered);
        }
    }
    for option in &options {
        syntax.push_space();
        syntax.append(option);
    }

    let mut branches: Vec<CommandSyntax> = Vec::new();
    let mut has_empty = false;
    for alternative in &spec.grammar.alternatives {
        let Some(first) = alternative.arguments.first() else {
            has_empty = true;
            continue;
        };
        if first.cardinality == CommandArgCardinality::Required {
            if let CommandArgKind::Choice { values } = &first.kind {
                for choice in values {
                    let mut branch = CommandSyntax::new();
                    branch.push(&choice.value, CommandSyntaxRole::Fixed);
                    push_unique_syntax(&mut branches, branch);
                }
                continue;
            }
        }
        let mut branch = CommandSyntax::new();
        render_argument(&mut branch, first);
        push_unique_syntax(&mut branches, branch);
    }

    if branches.is_empty() {
        return syntax;
    }

    if has_empty {
        syntax.push_space();
        if branches.len() == 1 {
            syntax.append(&wrapped_syntax(
                "[",
                &branches[0],
                "]",
                CommandSyntaxRole::Punctuation,
            ));
        } else {
            let choices = braced_choices(&branches);
            syntax.append(&wrapped_syntax(
                "[",
                &choices,
                "]",
                CommandSyntaxRole::Punctuation,
            ));
        }
    } else if branches.len() == 1 {
        syntax.push_space();
        syntax.append(&branches[0]);
    } else {
        syntax.push_space();
        syntax.append(&braced_choices(&branches));
    }
    syntax
}

/// Renders a compact label for a fixed literal or choice branch candidate at the next
/// argument position after `matched_words`.
///
/// Every compatible alternative contributes its remaining argument suffix; shared suffixes
/// are grouped in declaration order, empty variants make the group optional, and no
/// compatible alternative is hidden. Option lists are omitted until the alternative's
/// required leading literal or choice selectors are matched by `matched_words`. For example
/// `/session` branch `rm` renders `rm [{<session_id> confirm|confirm}]`, branch `ls` with a
/// bare alternative renders `ls [{current|all}]`, and `/model` branch `fallbacks` renders
/// `fallbacks {clear|reset|<provider/model:level,...>}`.
///
/// Spec: PROTO-API-08
pub fn compact_branch_label_syntax(
    spec: &CommandSpec,
    matched_words: &[&str],
    branch_value: &str,
) -> Option<CommandSyntax> {
    let matches = match_alternatives(spec, matched_words);
    let mut suffixes = Vec::new();
    for matched in &matches {
        let alternative = &spec.grammar.alternatives[matched.alternative_index];
        let Some(argument) = alternative.arguments.get(matched.state.argument_index) else {
            continue;
        };
        if !fixed_accepts(&argument.kind, branch_value) {
            continue;
        }
        let include_options = leading_required_selectors_matched(alternative, matched_words);
        suffixes.push(render_suffix(
            alternative,
            matched.state.argument_index + 1,
            include_options,
        ));
    }
    if suffixes.is_empty() {
        return None;
    }
    let mut syntax = CommandSyntax::new();
    syntax.push(branch_value, CommandSyntaxRole::Fixed);
    append_suffix_group(&mut syntax, suffixes);
    Some(syntax)
}

/// Renders the contextual compact syntax hint for already matched positional words.
///
/// With no matched branch, distinct first branches are grouped compactly. Once a branch
/// is selected, the visible command spelling, the matched branch tokens and the compact
/// union of all matching alternatives' remaining argument syntax are rendered without
/// hiding alternatives or optional empty forms.
///
/// Spec: PROTO-API-08
pub fn compact_hint_syntax(
    spec: &CommandSpec,
    visible_name: &str,
    matched_words: &[&str],
) -> CommandSyntax {
    if matched_words.is_empty() {
        return compact_usage_syntax(spec, visible_name);
    }
    let matches = match_alternatives(spec, matched_words);
    let Some(primary) = matches.first() else {
        return compact_usage_syntax(spec, visible_name);
    };
    let alternative = &spec.grammar.alternatives[primary.alternative_index];
    let mut syntax = CommandSyntax::new();
    syntax.push(visible_name, CommandSyntaxRole::Command);
    render_consumed_arguments(&mut syntax, &alternative.arguments, &primary.state);
    let mut representatives: Vec<&AlternativeMatch> = Vec::new();
    for matched in &matches {
        if let Some(existing) = representatives
            .iter_mut()
            .find(|existing| existing.alternative_index == matched.alternative_index)
        {
            if matched.state.argument_index < existing.state.argument_index {
                *existing = matched;
            }
        } else {
            representatives.push(matched);
        }
    }
    let suffixes = representatives
        .iter()
        .map(|matched| {
            let alternative = &spec.grammar.alternatives[matched.alternative_index];
            render_suffix(
                alternative,
                matched.state.argument_index,
                leading_required_selectors_matched(alternative, matched_words),
            )
        })
        .collect();
    append_suffix_group(&mut syntax, suffixes);
    syntax
}

fn render_suffix(
    alternative: &CommandAlternative,
    argument_index: usize,
    include_options: bool,
) -> CommandSyntax {
    let mut syntax = CommandSyntax::new();
    let mut started = false;
    if include_options {
        for option in &alternative.options {
            if started {
                syntax.push_space();
            }
            render_option(&mut syntax, option);
            started = true;
        }
    }
    for argument in &alternative.arguments[argument_index.min(alternative.arguments.len())..] {
        if started {
            syntax.push_space();
        }
        render_argument(&mut syntax, argument);
        started = true;
    }
    syntax
}

fn append_suffix_group(syntax: &mut CommandSyntax, suffixes: Vec<CommandSyntax>) {
    let mut unique: Vec<CommandSyntax> = Vec::new();
    for suffix in suffixes {
        if !unique.iter().any(|existing| existing.text == suffix.text) {
            unique.push(suffix);
        }
    }
    let has_empty = unique.iter().any(|suffix| suffix.text.is_empty());
    let nonempty: Vec<&CommandSyntax> = unique
        .iter()
        .filter(|suffix| !suffix.text.is_empty())
        .collect();
    if nonempty.is_empty() {
        return;
    }
    syntax.push_space();
    if nonempty.len() == 1 {
        if has_empty {
            syntax.push("[", CommandSyntaxRole::Punctuation);
            syntax.append(nonempty[0]);
            syntax.push("]", CommandSyntaxRole::Punctuation);
        } else {
            syntax.append(nonempty[0]);
        }
        return;
    }
    let mut choices = CommandSyntax::new();
    choices.push("{", CommandSyntaxRole::Punctuation);
    for (index, suffix) in nonempty.iter().enumerate() {
        if index > 0 {
            choices.push("|", CommandSyntaxRole::Punctuation);
        }
        choices.append(suffix);
    }
    choices.push("}", CommandSyntaxRole::Punctuation);
    if has_empty {
        syntax.push("[", CommandSyntaxRole::Punctuation);
        syntax.append(&choices);
        syntax.push("]", CommandSyntaxRole::Punctuation);
    } else {
        syntax.append(&choices);
    }
}

#[derive(Clone)]
struct ConsumedWord {
    argument_index: usize,
    word_index: usize,
    value: String,
    kind_token: bool,
    kind_fixed: bool,
}

#[derive(Clone)]
struct MatchState {
    argument_index: usize,
    consumed: Vec<ConsumedWord>,
}

struct AlternativeMatch {
    alternative_index: usize,
    state: MatchState,
}

fn match_alternatives(spec: &CommandSpec, words: &[&str]) -> Vec<AlternativeMatch> {
    let mut matched = Vec::new();
    for (alternative_index, alternative) in spec.grammar.alternatives.iter().enumerate() {
        let mut states = Vec::new();
        collect_match_states(
            &alternative.arguments,
            words,
            0,
            0,
            &mut Vec::new(),
            &mut states,
        );
        for state in states {
            if matched.iter().any(|existing: &AlternativeMatch| {
                existing.alternative_index == alternative_index
                    && existing.state.argument_index == state.argument_index
                    && existing.state.consumed.len() == state.consumed.len()
                    && existing
                        .state
                        .consumed
                        .iter()
                        .zip(&state.consumed)
                        .all(|(left, right)| {
                            left.argument_index == right.argument_index
                                && left.word_index == right.word_index
                        })
            }) {
                continue;
            }
            matched.push(AlternativeMatch {
                alternative_index,
                state,
            });
        }
    }

    // Reserved-keyword precedence: a Token branch cannot absorb a value that another
    // compatible alternative matches as a fixed literal or choice at the same word position.
    let fixed: Vec<(usize, String)> = matched
        .iter()
        .flat_map(|matched| {
            matched
                .state
                .consumed
                .iter()
                .filter(|consumed| consumed.kind_fixed)
                .map(|consumed| (consumed.word_index, consumed.value.clone()))
        })
        .collect();
    matched.retain(|matched| {
        !matched.state.consumed.iter().any(|consumed| {
            consumed.kind_token
                && fixed
                    .iter()
                    .any(|(word_index, value)| *word_index == consumed.word_index && *value == consumed.value)
        })
    });
    matched
}

fn collect_match_states(
    arguments: &[CommandArgSpec],
    words: &[&str],
    argument_index: usize,
    word_index: usize,
    consumed: &mut Vec<ConsumedWord>,
    states: &mut Vec<MatchState>,
) {
    if argument_index == arguments.len() {
        if word_index == words.len() {
            states.push(MatchState {
                argument_index,
                consumed: consumed.clone(),
            });
        }
        return;
    }
    let argument = &arguments[argument_index];
    let is_remainder = matches!(
        argument.kind,
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
    );

    if word_index == words.len() {
        states.push(MatchState {
            argument_index,
            consumed: consumed.clone(),
        });
        match argument.cardinality {
            CommandArgCardinality::Optional | CommandArgCardinality::ZeroOrMore => {
                collect_match_states(
                    arguments,
                    words,
                    argument_index + 1,
                    word_index,
                    consumed,
                    states,
                );
            }
            _ => {}
        }
        return;
    }

    match argument.cardinality {
        CommandArgCardinality::Required | CommandArgCardinality::Optional => {
            if is_remainder {
                consumed.push(ConsumedWord {
                    argument_index,
                    word_index,
                    value: words[word_index].to_string(),
                    kind_token: false,
                    kind_fixed: false,
                });
                collect_match_states(
                    arguments,
                    words,
                    argument_index + 1,
                    words.len(),
                    consumed,
                    states,
                );
                consumed.pop();
            } else if argument_accepts_word(&argument.kind, words[word_index]) {
                consumed.push(ConsumedWord {
                    argument_index,
                    word_index,
                    value: words[word_index].to_string(),
                    kind_token: matches!(
                        argument.kind,
                        CommandArgKind::Token | CommandArgKind::SessionId
                    ),
                    kind_fixed: matches!(
                        argument.kind,
                        CommandArgKind::Literal { .. } | CommandArgKind::Choice { .. }
                    ),
                });
                collect_match_states(
                    arguments,
                    words,
                    argument_index + 1,
                    word_index + 1,
                    consumed,
                    states,
                );
                consumed.pop();
            }
            if argument.cardinality == CommandArgCardinality::Optional {
                collect_match_states(
                    arguments,
                    words,
                    argument_index + 1,
                    word_index,
                    consumed,
                    states,
                );
            }
        }
        CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore => {
            let minimum = if argument.cardinality == CommandArgCardinality::OneOrMore {
                1
            } else {
                0
            };
            let mut extras: Vec<ConsumedWord> = Vec::new();
            let mut count = 0usize;
            loop {
                if count >= minimum {
                    let base = consumed.len();
                    consumed.extend(extras.iter().cloned());
                    if word_index + count == words.len() {
                        states.push(MatchState {
                            argument_index,
                            consumed: consumed.clone(),
                        });
                    }
                    collect_match_states(
                        arguments,
                        words,
                        argument_index + 1,
                        word_index + count,
                        consumed,
                        states,
                    );
                    consumed.truncate(base);
                }
                if word_index + count >= words.len() {
                    break;
                }
                if !argument_accepts_word(&argument.kind, words[word_index + count]) {
                    break;
                }
                extras.push(ConsumedWord {
                    argument_index,
                    word_index: word_index + count,
                    value: words[word_index + count].to_string(),
                    kind_token: matches!(
                        argument.kind,
                        CommandArgKind::Token | CommandArgKind::SessionId
                    ),
                    kind_fixed: matches!(
                        argument.kind,
                        CommandArgKind::Literal { .. } | CommandArgKind::Choice { .. }
                    ),
                });
                count += 1;
            }
        }
    }
}

fn argument_accepts_word(kind: &CommandArgKind, word: &str) -> bool {
    match kind {
        CommandArgKind::Token | CommandArgKind::SessionId => true,
        CommandArgKind::Literal { value, .. } => value == word,
        CommandArgKind::Choice { values } => values.iter().any(|choice| choice.value == word),
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder => true,
    }
}

fn fixed_accepts(kind: &CommandArgKind, value: &str) -> bool {
    match kind {
        CommandArgKind::Literal { value: literal, .. } => literal == value,
        CommandArgKind::Choice { values } => values.iter().any(|choice| choice.value == value),
        _ => false,
    }
}

pub(super) fn leading_required_fixed_arguments(
    alternative: &CommandAlternative,
) -> &[CommandArgSpec] {
    let count = alternative
        .arguments
        .iter()
        .take_while(|argument| {
            argument.cardinality == CommandArgCardinality::Required
                && matches!(
                    argument.kind,
                    CommandArgKind::Literal { .. } | CommandArgKind::Choice { .. }
                )
        })
        .count();
    &alternative.arguments[..count]
}

fn leading_required_selectors_matched(
    alternative: &CommandAlternative,
    words: &[&str],
) -> bool {
    leading_required_fixed_arguments(alternative)
        .iter()
        .enumerate()
        .all(|(index, argument)| {
            words
                .get(index)
                .is_some_and(|word| fixed_accepts(&argument.kind, word))
        })
}

fn render_consumed_arguments(
    syntax: &mut CommandSyntax,
    arguments: &[CommandArgSpec],
    state: &MatchState,
) {
    let consumed_limit = state.argument_index.min(arguments.len());
    for (argument_index, argument) in arguments.iter().enumerate().take(consumed_limit) {
        let entries: Vec<&ConsumedWord> = state
            .consumed
            .iter()
            .filter(|consumed| consumed.argument_index == argument_index)
            .collect();
        if entries.is_empty() {
            continue;
        }
        match &argument.kind {
            CommandArgKind::Literal { value, .. } => {
                syntax.push_space();
                syntax.push(value, CommandSyntaxRole::Fixed);
            }
            CommandArgKind::Choice { .. } => {
                for entry in entries {
                    syntax.push_space();
                    syntax.push(&entry.value, CommandSyntaxRole::Fixed);
                }
            }
            CommandArgKind::Token
            | CommandArgKind::SessionId
            | CommandArgKind::FreeTextRemainder
            | CommandArgKind::RawRemainder => {
                syntax.push_space();
                render_placeholder(syntax, argument_label(argument));
            }
        }
    }
}

fn render_alternative(
    syntax: &mut CommandSyntax,
    command_name: &str,
    alternative: &CommandAlternative,
) {
    syntax.push(command_name, CommandSyntaxRole::Command);
    for option in &alternative.options {
        syntax.push_space();
        render_option(syntax, option);
    }
    for argument in &alternative.arguments {
        syntax.push_space();
        render_argument(syntax, argument);
    }
}

fn render_argument(syntax: &mut CommandSyntax, argument: &CommandArgSpec) {
    let bracketed = matches!(
        argument.cardinality,
        CommandArgCardinality::Optional | CommandArgCardinality::ZeroOrMore
    );
    if bracketed {
        syntax.push("[", CommandSyntaxRole::Punctuation);
    }
    match &argument.kind {
        CommandArgKind::Literal { value, .. } => {
            syntax.push(value, CommandSyntaxRole::Fixed);
        }
        CommandArgKind::Choice { values } => render_choice(syntax, values),
        CommandArgKind::Token
        | CommandArgKind::SessionId
        | CommandArgKind::FreeTextRemainder
        | CommandArgKind::RawRemainder => {
            render_placeholder(syntax, argument_label(argument));
        }
    }
    if matches!(
        argument.cardinality,
        CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore
    ) {
        syntax.push("...", CommandSyntaxRole::Punctuation);
    }
    if bracketed {
        syntax.push("]", CommandSyntaxRole::Punctuation);
    }
}

fn render_option(syntax: &mut CommandSyntax, option: &CommandOptionSpec) {
    let mut forms = Vec::with_capacity(2);
    let mut long = CommandSyntax::new();
    long.push(&format!("--{}", option.long), CommandSyntaxRole::Option);
    render_option_value(&mut long, option);
    if option.repeatable {
        long.push("...", CommandSyntaxRole::Punctuation);
    }
    forms.push(long);
    if let Some(short) = option.short {
        let mut short_form = CommandSyntax::new();
        short_form.push(&format!("-{short}"), CommandSyntaxRole::Option);
        render_option_value(&mut short_form, option);
        if option.repeatable {
            short_form.push("...", CommandSyntaxRole::Punctuation);
        }
        forms.push(short_form);
    }
    syntax.push("[", CommandSyntaxRole::Punctuation);
    for (index, form) in forms.iter().enumerate() {
        if index > 0 {
            syntax.push("|", CommandSyntaxRole::Punctuation);
        }
        syntax.append(form);
    }
    syntax.push("]", CommandSyntaxRole::Punctuation);
}

fn render_option_value(syntax: &mut CommandSyntax, option: &CommandOptionSpec) {
    let CommandOptionArity::Value { kind, .. } = &option.arity else {
        return;
    };
    syntax.push_space();
    match kind {
        CommandArgKind::Literal { value, .. } => {
            syntax.push(value, CommandSyntaxRole::Fixed);
        }
        CommandArgKind::Choice { values } => render_choice(syntax, values),
        CommandArgKind::Token
        | CommandArgKind::SessionId
        | CommandArgKind::FreeTextRemainder
        | CommandArgKind::RawRemainder => {
            render_placeholder(syntax, &option.name);
        }
    }
}

fn render_choice(syntax: &mut CommandSyntax, values: &[super::CommandChoice]) {
    syntax.push("{", CommandSyntaxRole::Punctuation);
    for (index, choice) in values.iter().enumerate() {
        if index > 0 {
            syntax.push("|", CommandSyntaxRole::Punctuation);
        }
        syntax.push(&choice.value, CommandSyntaxRole::Fixed);
    }
    syntax.push("}", CommandSyntaxRole::Punctuation);
}

fn render_placeholder(syntax: &mut CommandSyntax, label: &str) {
    syntax.push("<", CommandSyntaxRole::Punctuation);
    syntax.push(label, CommandSyntaxRole::Parameter);
    syntax.push(">", CommandSyntaxRole::Punctuation);
}

fn argument_label(argument: &CommandArgSpec) -> &str {
    argument
        .syntax_label
        .as_deref()
        .filter(|label| !label.is_empty())
        .unwrap_or(&argument.name)
}

fn push_unique_syntax(syntaxes: &mut Vec<CommandSyntax>, candidate: CommandSyntax) {
    if !syntaxes
        .iter()
        .any(|existing| existing.text == candidate.text)
    {
        syntaxes.push(candidate);
    }
}

fn wrapped_syntax(
    prefix: &str,
    inner: &CommandSyntax,
    suffix: &str,
    role: CommandSyntaxRole,
) -> CommandSyntax {
    let mut syntax = CommandSyntax::new();
    syntax.push(prefix, role);
    syntax.append(inner);
    syntax.push(suffix, role);
    syntax
}

fn braced_choices(branches: &[CommandSyntax]) -> CommandSyntax {
    let mut syntax = CommandSyntax::new();
    syntax.push("{", CommandSyntaxRole::Punctuation);
    for (index, branch) in branches.iter().enumerate() {
        if index > 0 {
            syntax.push("|", CommandSyntaxRole::Punctuation);
        }
        syntax.append(branch);
    }
    syntax.push("}", CommandSyntaxRole::Punctuation);
    syntax
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative, CommandChoice,
        CommandGrammar, CommandInputPolicy, CommandOptionArity, CommandOptionSpec, CommandSpec,
    };

    fn argument(
        name: &str,
        kind: CommandArgKind,
        cardinality: CommandArgCardinality,
    ) -> CommandArgSpec {
        CommandArgSpec {
            name: name.to_string(),
            syntax_label: None,
            kind,
            cardinality,
            candidate_source: None,
            raw_syntax: None,
        }
    }

    fn literal(name: &str, value: &str, cardinality: CommandArgCardinality) -> CommandArgSpec {
        argument(
            name,
            CommandArgKind::Literal {
                value: value.to_string(),
                description: format!("{value} purpose"),
            },
            cardinality,
        )
    }

    fn choice(name: &str, values: &[&str], cardinality: CommandArgCardinality) -> CommandArgSpec {
        argument(
            name,
            CommandArgKind::Choice {
                values: values
                    .iter()
                    .map(|value| CommandChoice {
                        value: (*value).to_string(),
                        description: format!("{value} purpose"),
                    })
                    .collect(),
            },
            cardinality,
        )
    }

    fn spec(name: &str, alternatives: Vec<Vec<CommandArgSpec>>) -> CommandSpec {
        CommandSpec {
            name: name.to_string(),
            aliases: Vec::new(),
            summary: "summary".to_string(),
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

    fn token(name: &str, cardinality: CommandArgCardinality) -> CommandArgSpec {
        argument(name, CommandArgKind::Token, cardinality)
    }

    fn session_spec() -> CommandSpec {
        spec(
            "/session",
            vec![
                vec![
                    choice("action", &["sw"], CommandArgCardinality::Required),
                    argument(
                        "session_id",
                        CommandArgKind::SessionId,
                        CommandArgCardinality::Required,
                    ),
                ],
                vec![choice(
                    "action",
                    &["ls"],
                    CommandArgCardinality::Required,
                )],
                vec![
                    choice("action", &["ls"], CommandArgCardinality::Required),
                    choice(
                        "scope",
                        &["current", "all"],
                        CommandArgCardinality::Required,
                    ),
                ],
                vec![
                    choice("action", &["rm"], CommandArgCardinality::Required),
                    argument(
                        "session_id",
                        CommandArgKind::SessionId,
                        CommandArgCardinality::Required,
                    ),
                    literal("confirm", "confirm", CommandArgCardinality::Required),
                ],
                vec![
                    choice("action", &["rm"], CommandArgCardinality::Required),
                    literal("confirm", "confirm", CommandArgCardinality::Required),
                ],
                vec![choice(
                    "action",
                    &["rm"],
                    CommandArgCardinality::Required,
                )],
            ],
        )
    }

    fn config_spec() -> CommandSpec {
        let set_path = token("path", CommandArgCardinality::Required);
        let mut value = argument(
            "value",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        );
        value.syntax_label = Some("raw TOML".to_string());
        spec(
            "/config",
            vec![
                Vec::new(),
                vec![
                    literal("action", "show", CommandArgCardinality::Required),
                    token("path", CommandArgCardinality::Optional),
                ],
                vec![literal(
                    "action",
                    "status",
                    CommandArgCardinality::Required,
                )],
                vec![
                    literal("action", "set", CommandArgCardinality::Required),
                    set_path,
                    value,
                ],
                vec![
                    literal("action", "unset", CommandArgCardinality::Required),
                    token("path", CommandArgCardinality::Required),
                ],
                vec![
                    literal("action", "save", CommandArgCardinality::Required),
                    literal("confirm", "confirm", CommandArgCardinality::Optional),
                ],
                vec![literal(
                    "action",
                    "reload",
                    CommandArgCardinality::Required,
                )],
            ],
        )
    }

    #[test]
    fn full_usage_renders_every_alternative_and_empty_form() {
        let drop_spec = spec(
            "/drop",
            vec![
                vec![
                    argument(
                        "target",
                        CommandArgKind::SessionId,
                        CommandArgCardinality::Required,
                    ),
                    literal("confirm", "confirm", CommandArgCardinality::Required),
                ],
                vec![literal(
                    "confirm",
                    "confirm",
                    CommandArgCardinality::Required,
                )],
            ],
        );
        assert_eq!(
            drop_spec.usage(),
            "/drop <target> confirm\n/drop confirm"
        );
        assert_eq!(
            drop_spec.usage_for_name("/d"),
            "/d <target> confirm\n/d confirm"
        );
        let empty = spec("/help", vec![Vec::new()]);
        assert_eq!(empty.usage(), "/help");
    }

    #[test]
    fn grouped_help_renders_headings_single_lines_with_spans_and_bare_empty_forms() {
        let mut exit = spec("/exit", vec![Vec::new()]);
        exit.aliases.push("/q".to_string());
        exit.summary = "exit the CLI".to_string();
        let mut config = config_spec();
        config.aliases.push("/c".to_string());
        config.summary = "inspect or edit configuration".to_string();

        let syntax = help_syntax(&[exit, config]);
        assert_eq!(
            syntax.text,
            "commands:\n  /config (aliases: /c) — inspect or edit configuration\n    /config\n    /config show [<path>]\n    /config status\n    /config set <path> <raw TOML>\n    /config unset <path>\n    /config save [confirm]\n    /config reload\n  /exit (aliases: /q) — exit the CLI"
        );
        let mut cursor = 0;
        for span in &syntax.spans {
            assert!(span.range.start >= cursor);
            assert!(span.range.end > span.range.start);
            assert!(syntax.text.is_char_boundary(span.range.start));
            assert!(syntax.text.is_char_boundary(span.range.end));
            cursor = span.range.end;
        }
        let heading_aliases: Vec<&str> = syntax
            .spans
            .iter()
            .filter(|span| span.role == CommandSyntaxRole::Command)
            .map(|span| &syntax.text[span.range.clone()])
            .filter(|token| matches!(*token, "/c" | "/q"))
            .collect();
        assert_eq!(heading_aliases, vec!["/c", "/q"]);
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == CommandSyntaxRole::Fixed));
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == CommandSyntaxRole::Parameter));
    }

    #[test]
    fn full_usage_renders_labels_choices_cardinalities_and_options() {
        let mut new = spec(
            "/new",
            vec![vec![argument(
                "title",
                CommandArgKind::FreeTextRemainder,
                CommandArgCardinality::Optional,
            )]],
        );
        new.grammar.alternatives[0]
            .options
            .push(CommandOptionSpec {
                name: "directory".to_string(),
                long: "dir".to_string(),
                short: Some('d'),
                description: "set directory".to_string(),
                arity: CommandOptionArity::Value {
                    kind: CommandArgKind::Token,
                    candidate_source: None,
                },
                repeatable: false,
            });
        assert_eq!(
            new.usage(),
            "/new [--dir <directory>|-d <directory>] [<title>]"
        );
        let mut tagged = spec(
            "/tag",
            vec![vec![
                token("name", CommandArgCardinality::Required),
                choice("mode", &["a", "b"], CommandArgCardinality::ZeroOrMore),
                literal("end", "end", CommandArgCardinality::OneOrMore),
            ]],
        );
        tagged.grammar.alternatives[0]
            .options
            .push(CommandOptionSpec {
                name: "flag".to_string(),
                long: "flag".to_string(),
                short: Some('f'),
                description: "flag".to_string(),
                arity: CommandOptionArity::Flag,
                repeatable: true,
            });
        assert_eq!(
            tagged.usage(),
            "/tag [--flag...|-f...] <name> [{a|b}...] end..."
        );
        let labeled = config_spec();
        assert!(labeled
            .usage()
            .contains("/config set <path> <raw TOML>"));
    }

    #[test]
    fn compact_usage_groups_distinct_first_branches() {
        assert_eq!(
            session_spec().compact_usage(),
            "/session {sw|ls|rm}"
        );
        assert_eq!(
            config_spec().compact_usage(),
            "/config [{show|status|set|unset|save|reload}]"
        );
        let mut model = spec(
            "/model",
            vec![
                Vec::new(),
                vec![
                    literal("action", "ls", CommandArgCardinality::Required),
                    literal("all", "--all", CommandArgCardinality::Required),
                ],
                vec![
                    literal("action", "ls", CommandArgCardinality::Required),
                    literal("all", "--all", CommandArgCardinality::Required),
                    token("provider", CommandArgCardinality::Optional),
                ],
                vec![literal(
                    "action",
                    "reset",
                    CommandArgCardinality::Required,
                )],
                vec![{
                    let mut model = token("model", CommandArgCardinality::Required);
                    model.syntax_label = Some("provider/model:level".to_string());
                    model
                }],
            ],
        );
        assert_eq!(
            model.compact_usage(),
            "/model [{ls|reset|<provider/model:level>}]"
        );
        model.aliases.push("/m".to_string());
        assert_eq!(
            model.compact_usage_for_name("/m"),
            "/m [{ls|reset|<provider/model:level>}]"
        );
    }

    #[test]
    fn branch_labels_include_matching_remaining_suffix() {
        let session = session_spec();
        assert_eq!(
            compact_branch_label_syntax(&session, &[], "rm")
                .expect("rm branch label")
                .text,
            "rm [{<session_id> confirm|confirm}]"
        );
        assert_eq!(
            compact_branch_label_syntax(&session, &["rm"], "confirm")
                .expect("confirm branch label")
                .text,
            "confirm"
        );
        assert_eq!(
            compact_branch_label_syntax(&session, &[], "ls")
                .expect("ls branch label")
                .text,
            "ls [{current|all}]"
        );
        let drop = spec(
            "/drop",
            vec![
                vec![
                    argument(
                        "target",
                        CommandArgKind::SessionId,
                        CommandArgCardinality::Required,
                    ),
                    literal("confirm", "confirm", CommandArgCardinality::Required),
                ],
                vec![literal(
                    "confirm",
                    "confirm",
                    CommandArgCardinality::Required,
                )],
            ],
        );
        assert_eq!(
            compact_branch_label_syntax(&drop, &[], "confirm")
                .expect("drop confirm label")
                .text,
            "confirm"
        );
    }

    #[test]
    fn branch_labels_and_hints_include_shared_alternative_suffixes() {
        let mut model = spec(
            "/model",
            vec![
                Vec::new(),
                vec![
                    literal("action", "ls", CommandArgCardinality::Required),
                    literal("all", "--all", CommandArgCardinality::Required),
                ],
                vec![
                    literal("action", "ls", CommandArgCardinality::Required),
                    token("provider", CommandArgCardinality::Optional),
                ],
                vec![
                    literal("action", "refresh", CommandArgCardinality::Required),
                    token("provider", CommandArgCardinality::Optional),
                ],
                vec![literal(
                    "action",
                    "reset",
                    CommandArgCardinality::Required,
                )],
                vec![
                    literal("action", "fallbacks", CommandArgCardinality::Required),
                    literal("clear", "clear", CommandArgCardinality::Required),
                ],
                vec![
                    literal("action", "fallbacks", CommandArgCardinality::Required),
                    literal("reset", "reset", CommandArgCardinality::Required),
                ],
                vec![
                    literal("action", "fallbacks", CommandArgCardinality::Required),
                    token("fallbacks", CommandArgCardinality::Required),
                ],
                vec![
                    token("model", CommandArgCardinality::Required),
                    token("fallback", CommandArgCardinality::ZeroOrMore),
                ],
            ],
        );
        model.grammar.alternatives[7].arguments[1].syntax_label =
            Some("provider/model:level,...".to_string());
        model.grammar.alternatives[8].arguments[0].syntax_label =
            Some("provider/model:level".to_string());
        model.grammar.alternatives[8].arguments[1].syntax_label =
            Some("provider/model:level".to_string());
        assert_eq!(
            model.compact_usage(),
            "/model [{ls|refresh|reset|fallbacks|<provider/model:level>}]"
        );
        assert_eq!(
            compact_branch_label_syntax(&model, &[], "ls")
                .expect("ls branch label")
                .text,
            "ls {--all|[<provider>]}"
        );
        assert_eq!(
            compact_branch_label_syntax(&model, &[], "fallbacks")
                .expect("fallbacks branch label")
                .text,
            "fallbacks {clear|reset|<provider/model:level,...>}"
        );
        assert_eq!(
            compact_hint_syntax(&model, "/model", &["ls"]).text,
            "/model ls {--all|[<provider>]}"
        );
        assert_eq!(
            compact_hint_syntax(&model, "/model", &["refresh"]).text,
            "/model refresh [<provider>]"
        );
        assert_eq!(
            compact_hint_syntax(&model, "/model", &["fallbacks"]).text,
            "/model fallbacks {clear|reset|<provider/model:level,...>}"
        );
    }

    #[test]
    fn contextual_hints_select_branches_and_reserved_literals() {
        let session = session_spec();
        assert_eq!(
            compact_hint_syntax(&session, "/session", &[]).text,
            "/session {sw|ls|rm}"
        );
        assert_eq!(
            compact_hint_syntax(&session, "/session", &["rm"]).text,
            "/session rm [{<session_id> confirm|confirm}]"
        );
        assert_eq!(
            compact_hint_syntax(&session, "/session", &["ls"]).text,
            "/session ls [{current|all}]"
        );
        assert_eq!(
            compact_hint_syntax(&session, "/session", &["rm", "confirm"]).text,
            "/session rm confirm"
        );
        assert_eq!(
            compact_hint_syntax(&session, "/session", &["rm", "session-2"]).text,
            "/session rm <session_id> confirm"
        );

        let drop = spec(
            "/drop",
            vec![
                vec![
                    argument(
                        "target",
                        CommandArgKind::SessionId,
                        CommandArgCardinality::Required,
                    ),
                    literal("confirm", "confirm", CommandArgCardinality::Required),
                ],
                vec![literal(
                    "confirm",
                    "confirm",
                    CommandArgCardinality::Required,
                )],
            ],
        );
        assert_eq!(
            compact_hint_syntax(&drop, "/drop", &[]).text,
            "/drop {<target>|confirm}"
        );
        assert_eq!(
            compact_hint_syntax(&drop, "/drop", &["confirm"]).text,
            "/drop confirm"
        );
    }

    #[test]
    fn syntax_spans_cover_semantic_tokens_and_are_not_serialized() {
        let mut session = session_spec();
        session.aliases.push("/s".to_string());
        let syntax = session.usage_syntax_for_name("/s");
        assert!(syntax.text.starts_with("/s "));
        let mut cursor = 0;
        for span in &syntax.spans {
            assert!(span.range.start >= cursor);
            assert!(span.range.end > span.range.start);
            assert!(syntax.text.is_char_boundary(span.range.start));
            assert!(syntax.text.is_char_boundary(span.range.end));
            cursor = span.range.end;
        }
        assert_eq!(
            syntax.spans.first().map(|span| span.role),
            Some(CommandSyntaxRole::Command)
        );
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == CommandSyntaxRole::Fixed));
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == CommandSyntaxRole::Parameter));
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == CommandSyntaxRole::Punctuation));

        let mut new = spec(
            "/new",
            vec![vec![argument(
                "title",
                CommandArgKind::FreeTextRemainder,
                CommandArgCardinality::Optional,
            )]],
        );
        new.grammar.alternatives[0]
            .options
            .push(CommandOptionSpec {
                name: "directory".to_string(),
                long: "dir".to_string(),
                short: Some('d'),
                description: "set directory".to_string(),
                arity: CommandOptionArity::Value {
                    kind: CommandArgKind::Token,
                    candidate_source: None,
                },
                repeatable: false,
            });
        let syntax = new.usage_syntax();
        assert_eq!(
            syntax
                .spans
                .iter()
                .filter(|span| span.role == CommandSyntaxRole::Option)
                .map(|span| &syntax.text[span.range.clone()])
                .collect::<Vec<_>>(),
            vec!["--dir", "-d"]
        );
    }

    #[test]
    fn syntax_labels_require_non_fixed_nonblank_single_line_arguments() {
        let mut fixed = spec(
            "/fixed",
            vec![vec![literal("op", "run", CommandArgCardinality::Required)]],
        );
        fixed.grammar.alternatives[0].arguments[0].syntax_label = Some("label".to_string());
        assert!(crate::parse_command("/fixed run", std::slice::from_ref(&fixed)).is_err());

        for label in ["", "   ", "line\nbreak", "control\tlabel"] {
            let mut invalid = spec(
                "/free",
                vec![vec![token("value", CommandArgCardinality::Required)]],
            );
            invalid.grammar.alternatives[0].arguments[0].syntax_label =
                Some(label.to_string());
            assert!(
                crate::parse_command("/free value", std::slice::from_ref(&invalid)).is_err(),
                "invalid label must be rejected: {label:?}"
            );
        }

        let mut remainder = spec(
            "/raw",
            vec![vec![argument(
                "value",
                CommandArgKind::RawRemainder,
                CommandArgCardinality::Required,
            )]],
        );
        remainder.grammar.alternatives[0].arguments[0].syntax_label = Some("raw TOML".to_string());
        assert!(crate::parse_command("/raw x = 1", std::slice::from_ref(&remainder)).is_ok());
    }
}
