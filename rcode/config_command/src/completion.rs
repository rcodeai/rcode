use crate::config_command_spec;
use rcode_config_contract::{BindingRegistry, ConfigEditor, PresentationMetadata, SafePathCandidate};
use rcode_core::Scope;
use rcode_protocol::{
    classify_command_name, parse_command, CommandHistory, CommandInvocation, CompletionResult,
    SegmentedCandidate,
};
use std::fmt::Write as _;

/// Context key used by Protocol's segmented `/config` path completion.
pub const CONFIG_PATH_CANDIDATES: &str = "config_paths";

/// Verified owner-declared completion leaves and their static purpose text.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ConfigCompletionPaths {
    paths: Vec<SegmentedCandidate>,
    descriptions: Vec<&'static str>,
}

impl std::iter::FromIterator<(SegmentedCandidate, &'static str)> for ConfigCompletionPaths {
    fn from_iter<T: IntoIterator<Item = (SegmentedCandidate, &'static str)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, upper) = iter.size_hint();
        let capacity = upper.unwrap_or(lower);
        let mut paths = Vec::with_capacity(capacity);
        let mut descriptions = Vec::with_capacity(capacity);
        for (path, description) in iter {
            paths.push(path);
            descriptions.push(description);
        }
        Self {
            paths,
            descriptions,
        }
    }
}

impl ConfigCompletionPaths {
    /// Builds verified display paths synchronously from composition metadata.
    pub fn from_scope(scope: &Scope) -> Self {
        let Some(registry) = scope.service::<BindingRegistry>() else {
            return Self::default();
        };
        let Ok(graph) = registry.verify() else {
            return Self::default();
        };
        paths_from_metadata(graph.presentation_metadata_iter())
    }

    /// Returns the safe leaves supplied to Protocol's segmented completion engine.
    pub fn paths(&self) -> &[SegmentedCandidate] {
        &self.paths
    }

    /// Refines Protocol candidates with the matching action, leaf, or branch description.
    pub fn describe(&self, input: &str, result: &mut CompletionResult) {
        let Some((start, _)) = result.replace_range else {
            return;
        };
        let Some(prefix) = input.get(..start) else {
            return;
        };
        let Some(slot) = completion_slot(input, prefix) else {
            return;
        };

        for candidate in &mut result.candidates {
            let description = match slot {
                CompletionSlot::Action => action_description(&candidate.label),
                CompletionSlot::SaveConfirmation if candidate.label == "confirm" => {
                    Some("confirm saving changes to the active configuration file")
                }
                CompletionSlot::SaveConfirmation => None,
                CompletionSlot::Path => self.description_for_path_label(&candidate.label),
            };
            if let Some(description) = description {
                candidate.description.clear();
                candidate.description.push_str(description);
            }
        }
    }

    /// Restricts the Protocol-selected history policy for paths without exact owner attestation.
    pub fn history(&self, input: &str, eligibility: CommandHistory) -> CommandHistory {
        let spec = config_command_spec();
        let invocation = match parse_command(input, std::slice::from_ref(&spec)) {
            Ok(invocation) => invocation,
            Err(_) if is_config_submission(input) => return process_only(eligibility),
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
            if !self.paths.iter().any(|candidate| candidate.value == path.value) {
                return process_only(eligibility);
            }
        }
        eligibility
    }

    fn description_for_path_label(&self, label: &str) -> Option<&'static str> {
        if let Some(index) = self.paths.iter().position(|path| path.value == label) {
            return self.descriptions.get(index).copied();
        }
        self.paths
            .iter()
            .any(|path| {
                path.boundaries
                    .iter()
                    .any(|boundary| path.value.get(..*boundary) == Some(label))
            })
            .then_some("browse nested settings")
    }
}

/// Collects owner-declared path candidates, failing closed on editor errors.
pub async fn safe_completion_paths(scope: &Scope) -> ConfigCompletionPaths {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.complete_path(&[]).await {
            Ok(candidates) => paths_from_candidates(candidates),
            Err(_) => ConfigCompletionPaths::default(),
        };
    }
    ConfigCompletionPaths::from_scope(scope)
}

fn paths_from_candidates(candidates: impl IntoIterator<Item = SafePathCandidate>) -> ConfigCompletionPaths {
    candidates
        .into_iter()
        .map(|candidate| {
            (
                display_segmented_path(candidate.path.segments()),
                candidate.description,
            )
        })
        .collect()
}

fn paths_from_metadata<'a>(
    metadata: impl IntoIterator<Item = &'a PresentationMetadata>,
) -> ConfigCompletionPaths {
    metadata
        .into_iter()
        .map(|metadata| {
            (
                display_segmented_path(metadata.key().path().segments().iter().copied()),
                metadata.description(),
            )
        })
        .collect()
}

fn completion_slot(input: &str, prefix: &str) -> Option<CompletionSlot> {
    let command = classify_command_name(input)?;
    if command.ambiguous || command.decoded_name != "/config" {
        return None;
    }
    let spec = config_command_spec();
    let invocation = parse_command(prefix, std::slice::from_ref(&spec)).ok();
    Some(match invocation {
        Some(invocation) if invocation.arguments.is_empty() => CompletionSlot::Action,
        Some(invocation)
            if invocation.arguments.len() == 1
                && argument(&invocation, "action").is_some_and(|argument| argument.value == "save") =>
        {
            CompletionSlot::SaveConfirmation
        }
        _ => CompletionSlot::Path,
    })
}

#[derive(Clone, Copy)]
enum CompletionSlot {
    Action,
    SaveConfirmation,
    Path,
}

fn action_description(label: &str) -> Option<&'static str> {
    match label {
        "show" => Some("show safe configuration settings"),
        "status" => Some("show configuration status"),
        "set" => Some("set a temporary configuration override"),
        "unset" => Some("remove a temporary configuration override"),
        "save" => Some("save accepted changes to the active configuration file"),
        _ => None,
    }
}


fn argument<'a>(
    invocation: &'a CommandInvocation,
    name: &str,
) -> Option<&'a rcode_protocol::CommandArgument> {
    invocation.arguments.iter().find(|argument| argument.name == name)
}

fn is_config_submission(input: &str) -> bool {
    classify_command_name(input)
        .is_some_and(|classification| classification.decoded_name == "/config")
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
            boundaries.push(value.len());
        }
        append_toml_key(&mut value, segment.as_ref());
        first = false;
    }
    SegmentedCandidate { value, boundaries }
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
