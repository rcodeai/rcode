use rcode_config_contract::{
    BindingRegistry, ConfigEditor, InputSyntax, PresentationMetadata, SafePathCandidate,
};
use rcode_core::Scope;
use rcode_protocol::{
    classify_command_name, parse_command, CommandHistory, CommandInputSource, CommandInvocation,
    CommandRawSyntaxSource, CommandSpec, RawSyntax, RawSyntaxEntry, SegmentedCandidate,
    SegmentBoundary,
};
use std::fmt::Write as _;

/// Context key declared by the shared `/config` descriptor.
pub(super) const CONFIG_PATH_CANDIDATES: &str = "config_paths";
/// Raw-syntax source key declared by the shared `/config set` value argument.
pub(super) const CONFIG_VALUES_SOURCE: &str = "config_values";

pub(super) fn checkpoint_sources(scope: &Scope) -> Vec<CommandInputSource> {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return Vec::new();
    };
    let Ok(graph) = registry.verify() else {
        return Vec::new();
    };
    source_from_metadata(graph.presentation_metadata_iter())
}

pub(super) async fn input_sources(scope: &Scope) -> Vec<CommandInputSource> {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.complete_path(&[]).await {
            Ok(candidates) => source_from_candidates(candidates),
            Err(_) => Vec::new(),
        };
    }
    checkpoint_sources(scope)
}

pub(super) fn checkpoint_raw_syntax_sources(scope: &Scope) -> Vec<CommandRawSyntaxSource> {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return Vec::new();
    };
    let Ok(graph) = registry.verify() else {
        return Vec::new();
    };
    raw_syntax_from_metadata(graph.presentation_metadata_iter())
}

pub(super) async fn raw_syntax_sources(scope: &Scope) -> Vec<CommandRawSyntaxSource> {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.complete_path(&[]).await {
            Ok(candidates) => raw_syntax_from_candidates(candidates),
            Err(_) => Vec::new(),
        };
    }
    checkpoint_raw_syntax_sources(scope)
}

fn source_from_candidates(
    candidates: impl IntoIterator<Item = SafePathCandidate>,
) -> Vec<CommandInputSource> {
    source_from_paths(candidates.into_iter().map(|candidate| {
        (
            display_segmented_path(candidate.path.segments()),
            candidate.description,
        )
    }))
}

fn raw_syntax_from_candidates(
    candidates: impl IntoIterator<Item = SafePathCandidate>,
) -> Vec<CommandRawSyntaxSource> {
    raw_syntax_entries(candidates.into_iter().filter_map(|candidate| {
        candidate.syntax.map(|syntax| {
            (
                display_path(candidate.path.segments()),
                raw_syntax(syntax),
            )
        })
    }))
}

fn raw_syntax_from_metadata<'a>(
    metadata: impl IntoIterator<Item = &'a PresentationMetadata>,
) -> Vec<CommandRawSyntaxSource> {
    raw_syntax_entries(metadata.into_iter().filter_map(|metadata| {
        metadata.syntax().map(|syntax| {
            (
                display_path(metadata.key().path().segments().iter().copied()),
                raw_syntax(syntax),
            )
        })
    }))
}

fn raw_syntax_entries(
    entries: impl IntoIterator<Item = (String, RawSyntax)>,
) -> Vec<CommandRawSyntaxSource> {
    let mut entries: Vec<_> = entries
        .into_iter()
        .map(|(key, syntax)| RawSyntaxEntry { key, syntax })
        .collect();
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    entries.dedup_by(|left, right| left.key == right.key);
    if entries.is_empty() {
        return Vec::new();
    }
    vec![CommandRawSyntaxSource {
        key: CONFIG_VALUES_SOURCE,
        entries,
    }]
}

pub(super) fn raw_syntax(syntax: InputSyntax) -> RawSyntax {
    match syntax {
        InputSyntax::Bool => RawSyntax::Bool,
        InputSyntax::String => RawSyntax::String,
        InputSyntax::Enum(choices) => RawSyntax::Enum(choices),
        InputSyntax::BoolArray => RawSyntax::BoolArray,
        InputSyntax::StringArray => RawSyntax::StringArray,
        InputSyntax::EnumArray(choices) => RawSyntax::EnumArray(choices),
    }
}

fn source_from_metadata<'a>(
    metadata: impl IntoIterator<Item = &'a PresentationMetadata>,
) -> Vec<CommandInputSource> {
    source_from_paths(metadata.into_iter().map(|metadata| {
        (
            display_segmented_path(metadata.key().path().segments().iter().copied()),
            metadata.description(),
        )
    }))
}

fn source_from_paths(
    candidates: impl IntoIterator<Item = (SegmentedCandidate, &'static str)>,
) -> Vec<CommandInputSource> {
    let candidates: Vec<_> = candidates
        .into_iter()
        .map(|(mut candidate, description)| {
            candidate.description = description.to_string();
            candidate
        })
        .collect();
    if candidates.is_empty() {
        return Vec::new();
    }
    vec![CommandInputSource {
        key: CONFIG_PATH_CANDIDATES,
        candidates,
        list_separator: None,
    }]
}

pub(super) fn refine_history(
    spec: &CommandSpec,
    input: &str,
    sources: &[CommandInputSource],
    eligibility: CommandHistory,
) -> CommandHistory {
    let invocation = match parse_command(input, std::slice::from_ref(spec)) {
        Ok(invocation) => invocation,
        Err(_)
            if classify_command_name(input)
                .is_some_and(|classification| classification.decoded_name == spec.name) =>
        {
            return process_only(eligibility);
        }
        Err(_) => return eligibility,
    };

    let action = argument(&invocation, "action").map(|argument| argument.value.as_str());
    if action == Some("set") {
        return process_only(eligibility);
    }
    if matches!(action, Some("show" | "unset")) {
        let Some(path) = argument(&invocation, "path") else {
            return eligibility;
        };
        let has_verified_path = sources
            .iter()
            .filter(|source| source.key == CONFIG_PATH_CANDIDATES)
            .flat_map(|source| &source.candidates)
            .any(|candidate| candidate.value == path.value);
        if !has_verified_path {
            return process_only(eligibility);
        }
    }
    eligibility
}

fn argument<'a>(
    invocation: &'a CommandInvocation,
    name: &str,
) -> Option<&'a rcode_protocol::CommandArgument> {
    invocation.arguments.iter().find(|argument| argument.name == name)
}

fn process_only(eligibility: CommandHistory) -> CommandHistory {
    match eligibility {
        CommandHistory::None => CommandHistory::None,
        CommandHistory::Process | CommandHistory::Persistent => CommandHistory::Process,
    }
}

pub(super) fn display_segmented_path<I, S>(segments: I) -> SegmentedCandidate
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut value = String::new();
    let mut boundaries = Vec::new();
    let mut first = true;
    for segment in segments {
        if !first {
            value.push('.');
            boundaries.push(SegmentBoundary {
                end: value.len(),
                description: "browse nested settings",
            });
        }
        append_toml_key(&mut value, segment.as_ref());
        first = false;
    }
    let label = value.clone();
    SegmentedCandidate {
        value,
        boundaries,
        label,
        description: String::new(),
    }
}

pub(super) fn display_path<I, S>(segments: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut output = String::new();
    let mut first = true;
    for segment in segments {
        if !first {
            output.push('.');
        }
        append_toml_key(&mut output, segment.as_ref());
        first = false;
    }
    output
}

fn append_toml_key(output: &mut String, segment: &str) {
    if !segment.is_empty()
        && segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        output.push_str(segment);
        return;
    }

    output.push('"');
    for character in segment.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{8}' => output.push_str("\\b"),
            '\t' => output.push_str("\\t"),
            '\n' => output.push_str("\\n"),
            '\u{c}' => output.push_str("\\f"),
            '\r' => output.push_str("\\r"),
            value if is_display_control(value) => append_unicode_escape(output, value),
            value => output.push(value),
        }
    }
    output.push('"');
}

fn is_display_control(character: char) -> bool {
    character.is_control() || matches!(character, '\u{2028}' | '\u{2029}')
}

fn append_unicode_escape(output: &mut String, character: char) {
    let codepoint = character as u32;
    if codepoint <= 0xffff {
        let _ = write!(output, "\\u{codepoint:04X}");
    } else {
        let _ = write!(output, "\\U{codepoint:08X}");
    }
}
