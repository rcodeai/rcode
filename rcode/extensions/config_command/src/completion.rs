use crate::workspace;
use rcode_config_contract::{
    parse_editor_path, BindingRegistry, ConfigEditor, ConfigScope, InputSyntax, MapKeyCompletion,
    PresentationMetadata, SafePathCandidate, UnknownFields,
};
use rcode_core::Scope;
use rcode_protocol::{
    classify_command_name, parse_command, CommandContext, CommandHistory, CommandInputContext, CommandInputSource,
    CommandInvocation, CommandRawSyntaxSource, CommandSpec, RawArraySyntax, RawFloatSyntax,
    RawIntegerSyntax, RawMapKeyCompletion, RawMapKeySyntax, RawMapSyntax, RawObjectFieldSyntax,
    RawObjectSyntax, RawOneOfSyntax, RawSyntax, RawSyntaxEntry, RawUnknownFields,
    SegmentedCandidate, SegmentBoundary,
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
// Spec: CCM-API-04. Only verified static metadata participates in navigation.
#[derive(Clone)]
struct CatalogEntry {
    path: Vec<String>,
    syntax: Option<InputSyntax>,
    description: &'static str,
}

fn catalog(scope: &Scope) -> Vec<CatalogEntry> {
    let Some(registry) = scope.service::<BindingRegistry>() else { return Vec::new() };
    let Ok(graph) = registry.verify() else { return Vec::new() };
    graph.presentation_metadata_iter().map(|metadata| CatalogEntry {
        path: metadata.key().path().segments().iter().map(|s| (*s).to_owned()).collect(),
        syntax: metadata.syntax(),
        description: metadata.description(),
    }).collect()
}

async fn input_catalog(scope: &Scope) -> Vec<CatalogEntry> {
    if scope.service::<BindingRegistry>().is_some() {
        return catalog(scope);
    }
    let Some(editor) = scope.service::<dyn ConfigEditor>() else { return Vec::new() };
    let Ok(candidates) = editor.complete_path(&[]).await else { return Vec::new() };
    candidates.into_iter().map(|candidate| CatalogEntry {
        path: candidate.path.segments().to_vec(),
        syntax: candidate.syntax,
        description: candidate.description,
    }).collect()
}

fn descend(syntax: InputSyntax, path: &[String]) -> Vec<InputSyntax> {
    if path.is_empty() { return vec![syntax]; }
    match syntax {
        InputSyntax::Object(node) => node.fields.iter()
            .filter(|field| field.name == path[0])
            .flat_map(|field| descend(field.syntax, &path[1..])).collect(),
        InputSyntax::Map(node) => descend(node.value, &path[1..]),
        InputSyntax::OneOf(node) => node.alternatives.iter().copied()
            .flat_map(|item| descend(item, path)).collect(),
        _ => Vec::new(),
    }
}

fn resolve(catalog: &[CatalogEntry], path: &[String]) -> Vec<InputSyntax> {
    let mut resolved: Option<Vec<InputSyntax>> = None;
    for entry in catalog.iter().filter(|entry| path.starts_with(&entry.path)) {
        let Some(syntax) = entry.syntax else { continue };
        let nodes = descend(syntax, &path[entry.path.len()..]);
        if nodes.is_empty() { continue; }
        if resolved.as_ref().is_some_and(|previous| previous != &nodes) {
            return Vec::new();
        }
        resolved = Some(nodes);
    }
    resolved.unwrap_or_default()
}

fn children(syntax: InputSyntax, names: &mut Vec<&'static str>) {
    match syntax {
        InputSyntax::Object(node) => names.extend(node.fields.iter().map(|field| field.name)),
        InputSyntax::OneOf(node) => {
            for item in node.alternatives { children(*item, names); }
        }
        _ => {}
    }
}

fn navigable(syntax: InputSyntax) -> bool {
    match syntax {
        InputSyntax::Object(_) | InputSyntax::Map(_) => true,
        InputSyntax::OneOf(node) => node.alternatives.iter().copied().any(navigable),
        _ => false,
    }
}

fn opted_root<'a>(catalog: &'a [CatalogEntry], path: &[String]) -> Option<&'a CatalogEntry> {
    catalog.iter().find(|entry| entry.path == path && matches!(
        entry.syntax, Some(InputSyntax::Map(node))
            if node.key_completion == MapKeyCompletion::ConfiguredIds
    ))
}

// Return the last separator outside TOML quoted keys; quoted dots are never boundaries.
fn last_separator(path: &str) -> Option<usize> {
    let mut quote = None;
    let mut escaped = false;
    let mut last = None;
    for (offset, ch) in path.char_indices() {
        if escaped { escaped = false; continue; }
        match (quote, ch) {
            (Some('"'), '\\') => escaped = true,
            (Some(q), c) if q == c => quote = None,
            (None, '"' | '\'') => quote = Some(ch),
            (None, '.') => last = Some(offset),
            _ => {}
        }
    }
    last
}

fn spelling_boundaries(path: &str) -> Vec<SegmentBoundary> {
    let mut boundaries = Vec::new();
    let mut quote = None;
    let mut escaped = false;
    for (offset, ch) in path.char_indices() {
        if escaped { escaped = false; continue; }
        match (quote, ch) {
            (Some('"'), '\\') => escaped = true,
            (Some(q), c) if q == c => quote = None,
            (None, '"' | '\'') => quote = Some(ch),
            (None, '.') => boundaries.push(SegmentBoundary {
                end: offset + 1,
                description: "browse nested settings",
            }),
            _ => {}
        }
    }
    boundaries
}

const SHOW_LONG_OPTIONS: [&str; 8] = [
    "--source",
    "--apply",
    "--pending",
    "--origin",
    "--default",
    "--effective-origin",
    "--scope",
    "--target",
];

// Mirrors option scanning for completion context: show options may appear anywhere alongside the
// optional path, and only positional words select the path slot.
fn positional_preceding(context: &CommandInputContext) -> (Vec<&str>, bool) {
    let words: Vec<&str> = context.preceding.iter().map(String::as_str).collect();
    let mut positional = Vec::new();
    let mut options = true;
    let mut pending_value = false;
    let mut index = 0;
    while index < words.len() {
        let word = words[index];
        if options && word == "--" {
            options = false;
            pending_value = false;
            index += 1;
            continue;
        }
        if options && SHOW_LONG_OPTIONS.contains(&word) {
            if index + 1 < words.len() {
                index += 2;
            } else {
                pending_value = true;
                index += 1;
            }
            continue;
        }
        positional.push(word);
        index += 1;
    }
    if matches!(positional.first().copied(), Some("show" | "set" | "unset")) {
        return (positional, pending_value);
    }
    (words, false)
}

fn path_position(context: &CommandInputContext) -> Option<(String, Vec<String>)> {
    let (positional, pending_value) = positional_preceding(context);
    if pending_value {
        return None;
    }
    if !matches!(positional.first().copied(), Some("show" | "set" | "unset")) {
        return None;
    }
    if positional.len() != 1 { return None; }
    let active = context.active.as_deref().unwrap_or("");
    let Some(separator) = last_separator(active) else { return Some((String::new(), Vec::new())) };
    let prefix = &active[..separator];
    let path = parse_editor_path(prefix).ok()?;
    Some((active[..=separator].to_owned(), path.segments().to_vec()))
}

fn path_candidates(catalog: &[CatalogEntry], context: &CommandInputContext, keys: &[String]) -> Vec<CommandInputSource> {
    let Some((spelling, parent)) = path_position(context) else { return Vec::new() };
    let mut names: Vec<String> = catalog.iter()
        .filter(|entry| entry.path.starts_with(&parent) && entry.path.len() > parent.len())
        .map(|entry| entry.path[parent.len()].clone()).collect();
    let mut static_names = Vec::new();
    for syntax in resolve(catalog, &parent) { children(syntax, &mut static_names); }
    names.extend(static_names.into_iter().map(str::to_owned));
    names.extend(keys.iter().cloned());
    names.sort();
    names.dedup();
    let candidates = names.into_iter().flat_map(|name| {
        let mut path = parent.clone();
        path.push(name.clone());
        let mut candidate = display_segmented_path(&path);
        let mut value = spelling.clone();
        let partial = context.active.as_deref().unwrap_or("").get(spelling.len()..).unwrap_or("");
        append_matching_key(&mut value, partial, &name);
        let is_leaf = catalog.iter().find(|entry| entry.path == path);
        let branch = catalog.iter().any(|entry| entry.path.starts_with(&path) && entry.path.len() > path.len())
            || resolve(catalog, &path).into_iter().any(navigable);
        if parse_editor_path(&value).ok().as_ref().map(|parsed| parsed.segments()) != Some(path.as_slice()) {
            return Vec::new();
        }
        candidate.boundaries = spelling_boundaries(&spelling);
        candidate.value = value.clone();
        candidate.label = display_path(&path);
        let mut candidates = Vec::new();
        if let Some(leaf) = is_leaf {
            candidates.push((candidate.clone(), leaf.description));
        } else if !branch {
            candidates.push((candidate.clone(), "browse nested settings"));
        }
        if branch {
            value.push('.');
            candidate.boundaries.push(SegmentBoundary {
                end: value.len(),
                description: "browse nested settings",
            });
            candidate.value = value.clone();
            candidate.label = format!("{}.", display_path(&path));
            candidates.push((candidate, "browse nested settings"));
        }
        candidates
    });
    source_from_paths(candidates)
}

fn append_matching_key(output: &mut String, partial: &str, name: &str) {
    if let Some(quote) = partial.chars().next().filter(|ch| matches!(*ch, '"' | '\'')) {
        let complete = parse_editor_path(partial).ok();
        let closed = complete.is_some();
        let decoded = complete.or_else(|| parse_editor_path(&format!("{partial}{quote}")).ok());
        if let Some(path) = decoded {
            if let Some(rest) = name.strip_prefix(path.segments()[0].as_str()) {
                if !closed || rest.is_empty() {
                    if quote == '"' {
                        let mut encoded = String::new();
                        append_quoted_key(&mut encoded, rest);
                        output.push_str(partial);
                        if !closed { output.push_str(&encoded[1..]); }
                        return;
                    }
                    if !rest.contains('\'') && !rest.chars().any(is_display_control) {
                        output.push_str(partial);
                        if !closed { output.push_str(rest); output.push('\''); }
                        return;
                    }
                }
            }
        }
        if quote == '"' {
            if !complete_partial_escape(output, partial, name) {
                append_quoted_key(output, name);
            }
            return;
        }
    }
    append_toml_key(output, name);
}

// Preserve a partially typed TOML basic-string escape when it matches the next character.
fn complete_partial_escape(output: &mut String, partial: &str, name: &str) -> bool {
    for split in partial.char_indices().map(|(index, _)| index).rev() {
        if split == 0 { break; }
        let prefix = &partial[..split];
        let decoded = if prefix == "\"" {
            String::new()
        } else {
            let Ok(path) = parse_editor_path(&format!("{prefix}\"")) else { continue };
            path.segments()[0].clone()
        };
        let Some(rest) = name.strip_prefix(&decoded) else { continue };
        let Some(ch) = rest.chars().next() else { continue };
        let pending = &partial[split..];
        let mut basic = String::new();
        append_quoted_key(&mut basic, &ch.to_string());
        let unicode_short = format!("\\u{:04X}", ch as u32);
        let unicode_long = format!("\\U{:08X}", ch as u32);
        for encoded in [&basic[1..basic.len() - 1], unicode_short.as_str(), unicode_long.as_str()] {
            if !(encoded.starts_with("\\u") && ch as u32 > 0xffff)
                && pending.len() <= encoded.len()
                && encoded.is_char_boundary(pending.len())
                && encoded[..pending.len()].eq_ignore_ascii_case(pending)
            {
                output.push_str(partial);
                output.push_str(&encoded[pending.len()..]);
                let mut tail = String::new();
                append_quoted_key(&mut tail, &rest[ch.len_utf8()..]);
                output.push_str(&tail[1..]);
                return true;
            }
        }
    }
    false
}

pub(super) fn checkpoint_sources_for_input(scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> {
    path_candidates(&catalog(scope), context, &[])
}

pub(super) async fn input_sources_for_input(scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> {
    let catalog = input_catalog(scope).await;
    let mut keys = Vec::new();
    if let Some((_, parent)) = path_position(context) {
        if opted_root(&catalog, &parent).is_some() {
            if let (Some(ws_scope), Some(editor)) =
                (completion_workspace_scope(scope).await, scope.service::<dyn ConfigEditor>())
            {
                if let Ok(candidates) = editor.complete_path_scoped(&parent, ws_scope).await {
                    keys = candidates.into_iter().find(|candidate| candidate.path.segments() == parent)
                        .map_or_else(Vec::new, |candidate| candidate.configured_keys);
                }
            }
        }
    }
    path_candidates(&catalog, context, &keys)
}

/// Resolves the workspace completion scope only from the child Scope's trusted CommandContext.
async fn completion_workspace_scope(scope: &Scope) -> Option<ConfigScope> {
    let session_id = scope.service::<CommandContext>()?.session_id.clone()?;
    let canonical_cwd = workspace::active_workspace_cwd(scope, Some(&session_id)).await?;
    Some(ConfigScope::Workspace { canonical_cwd })
}

fn selected_path(context: &CommandInputContext) -> Option<&str> {
    let (positional, _) = positional_preceding(context);
    if positional.first().copied() == Some("set") {
        positional.get(1).copied()
    } else {
        None
    }
}

pub(super) fn checkpoint_raw_for_input(scope: &Scope, context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
    raw_for_catalog(&catalog(scope), context)
}

fn raw_for_catalog(catalog: &[CatalogEntry], context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
    let Some(key) = selected_path(context) else { return Vec::new() };
    let Ok(path) = parse_editor_path(key) else { return Vec::new() };
    let nodes = resolve(catalog, path.segments());
    let syntax = match nodes.as_slice() {
        [] => return Vec::new(),
        [syntax] => raw_syntax(*syntax),
        _ => RawSyntax::OneOf(RawOneOfSyntax {
            alternatives: nodes.into_iter().map(raw_syntax).collect(), rule: None,
        }),
    };
    raw_syntax_entries([(key.to_owned(), syntax)])
}

pub(super) async fn raw_for_input(scope: &Scope, context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
    let catalog = input_catalog(scope).await;
    let mut sources = raw_for_catalog(&catalog, context);
    let Some(marker) = &context.raw_root_key else { return sources };
    if marker.source_key != CONFIG_VALUES_SOURCE || marker.key_argument != "path"
        || selected_path(context) != Some(marker.key_value.as_str()) { return sources; }
    let Ok(path) = parse_editor_path(&marker.key_value) else { return sources };
    if opted_root(&catalog, path.segments()).is_none() { return sources; }
    if let (Some(ws_scope), Some(editor)) =
        (completion_workspace_scope(scope).await, scope.service::<dyn ConfigEditor>())
    {
        if let Ok(candidates) = editor.complete_path_scoped(path.segments(), ws_scope).await {
            if let Some(entry) = sources.first_mut().and_then(|source| source.entries.first_mut()) {
                entry.configured_keys = candidates.into_iter()
                    .find(|candidate| candidate.path.segments() == path.segments())
                    .map_or_else(Vec::new, |candidate| candidate.configured_keys);
            }
        }
    }
    sources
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
        .map(|(key, syntax)| RawSyntaxEntry { key, syntax, configured_keys: Vec::new() })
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
        InputSyntax::ConstrainedString(rule) => RawSyntax::ConstrainedString(rule),
        InputSyntax::Integer(node) => RawSyntax::Integer(RawIntegerSyntax {
            min: node.min, max: node.max, rule: node.rule,
        }),
        InputSyntax::Float(node) => RawSyntax::Float(RawFloatSyntax {
            min: node.min, max: node.max, finite: node.finite, rule: node.rule,
        }),
        InputSyntax::Array(node) => RawSyntax::Array(RawArraySyntax {
            items: Box::new(raw_syntax(node.items)), min_items: node.min_items,
            max_items: node.max_items, unique: node.unique, rule: node.rule,
        }),
        InputSyntax::Map(node) => RawSyntax::Map(RawMapSyntax {
            key: RawMapKeySyntax { non_empty: node.key.non_empty, rule: node.key.rule },
            value: Box::new(raw_syntax(node.value)),
            key_completion: match node.key_completion {
                MapKeyCompletion::None => RawMapKeyCompletion::None,
                MapKeyCompletion::ConfiguredIds => RawMapKeyCompletion::ConfiguredIds,
            },
            rule: node.rule,
        }),
        InputSyntax::Object(node) => RawSyntax::Object(RawObjectSyntax {
            fields: node.fields.iter().map(|field| RawObjectFieldSyntax {
                name: field.name, required: field.required, syntax: raw_syntax(field.syntax),
            }).collect(),
            unknown_fields: match node.unknown_fields {
                UnknownFields::Reject => RawUnknownFields::Reject,
                UnknownFields::Ignore => RawUnknownFields::Ignore,
                UnknownFields::OwnerSpecific(rule) => RawUnknownFields::OwnerSpecific(rule),
            },
            rule: node.rule,
        }),
        InputSyntax::OneOf(node) => RawSyntax::OneOf(RawOneOfSyntax {
            alternatives: node.alternatives.iter().copied().map(raw_syntax).collect(),
            rule: node.rule,
        }),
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
    if action == Some("set") || invocation.options.iter().any(|option| option.name == "target") {
        return process_only(eligibility);
    }
    if matches!(action, Some("show" | "unset")) {
        let Some(path) = argument(&invocation, "path") else {
            return eligibility;
        };
        let decoded = parse_editor_path(&path.value).ok();
        let has_verified_path = decoded.as_ref().is_some_and(|decoded| sources
            .iter()
            .filter(|source| source.key == CONFIG_PATH_CANDIDATES)
            .flat_map(|source| &source.candidates)
            .any(|candidate| parse_editor_path(&candidate.value).ok().as_ref() == Some(decoded)));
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
    append_quoted_key(output, segment);
}

fn append_quoted_key(output: &mut String, segment: &str) {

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

#[cfg(test)]
mod completion_tests {
    use super::*;
    use rcode_config_contract::{MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax};

    // Spec: CCM-API-04.
    static FIELDS: &[ObjectFieldSyntax] = &[ObjectFieldSyntax {
        name: "field", required: false, syntax: InputSyntax::Bool,
    }];
    static OBJECT: ObjectSyntax = ObjectSyntax {
        fields: FIELDS, unknown_fields: UnknownFields::Reject, rule: None,
    };
    static MAP: MapSyntax = MapSyntax {
        key: MapKeySyntax { non_empty: true, rule: None },
        value: InputSyntax::Object(&OBJECT), key_completion: MapKeyCompletion::None, rule: None,
    };
    static ONE_OF: OneOfSyntax = OneOfSyntax {
        alternatives: &[InputSyntax::String, InputSyntax::Bool], rule: None,
    };

    fn context(active: &str) -> CommandInputContext {
        CommandInputContext {
            preceding: vec!["show".into()],
            active: Some(active.into()),
            raw_root_key: None,
        }
    }

    #[test]
    fn quoted_manual_key_navigation_preserves_spelling_and_canonical_label() {
        let catalog = vec![CatalogEntry {
            path: vec!["root".into(), "map".into()],
            syntax: Some(InputSyntax::Map(&MAP)),
            description: "map",
        }];
        let sources = path_candidates(&catalog, &context("root.map.'private.key'.f"), &[]);
        let candidate = &sources[0].candidates[0];
        assert_eq!(candidate.value, "root.map.'private.key'.field");
        assert_eq!(candidate.label, "root.map.\"private.key\".field");
        assert_eq!(candidate.boundaries.iter().map(|boundary| boundary.end).collect::<Vec<_>>(),
            vec![5, 9, 23]);
    }

    #[test]
    fn partial_unicode_escape_and_scalar_one_of_are_leaf_completions() {
        let catalog = vec![CatalogEntry {
            path: vec!["root".into(), "éclair".into()],
            syntax: Some(InputSyntax::OneOf(&ONE_OF)),
            description: "scalar",
        }];
        let sources = path_candidates(&catalog, &context("root.\"\\u00E"), &[]);
        let candidate = &sources[0].candidates[0];
        assert_eq!(candidate.value, "root.\"\\u00E9clair\"");
        assert_eq!(candidate.label, "root.\"éclair\"");
        assert_eq!(sources[0].candidates.len(), 1);
        assert_eq!(candidate.boundaries.len(), 1);
    }
}
