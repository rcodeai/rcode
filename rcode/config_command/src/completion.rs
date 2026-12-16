use crate::config_command_spec;
use rcode_config_contract::{BindingRegistry, ConfigEditor, PresentationMetadata, SafePathCandidate};
use rcode_core::Scope;
use rcode_protocol::{
    classify_command_name, parse_command, CommandHistory, CommandInvocation, SegmentedCandidate,
    SegmentBoundary,
};
use std::fmt::Write as _;

/// Context key used by Protocol's segmented `/config` path completion.
pub const CONFIG_PATH_CANDIDATES: &str = "config_paths";

/// Verified owner-declared completion leaves.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ConfigCompletionPaths {
    paths: Vec<SegmentedCandidate>,
}

impl std::iter::FromIterator<(SegmentedCandidate, &'static str)> for ConfigCompletionPaths {
    fn from_iter<T: IntoIterator<Item = (SegmentedCandidate, &'static str)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, upper) = iter.size_hint();
        let mut paths = Vec::with_capacity(upper.unwrap_or(lower));
        for (mut path, description) in iter {
            path.description = description.to_string();
            paths.push(path);
        }
        Self { paths }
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
