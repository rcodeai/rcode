use crate::workspace;
use rcode_config_contract::{
    parse_editor_path, BindingRegistry, ConfigEditor, ConfigScope, InputSyntax, MapKeyCompletion,
    PresentationMetadata, SafePathCandidate, UnknownFields, ValueCompletion,
};
use rcode_core::Scope;
use rcode_protocol::{
    append_model_preset_candidates, classify_command_name, model_catalog_completion_candidates,
    operation_message_kinds, parse_command, CommandCandidateValue, CommandContext, CommandHistory,
    CommandInputContext, CommandInputSource, CommandInvocation, CommandRawSyntaxSource,
    CommandRegistry, CommandSpec, ContextManager, ProviderRegistry, RawArraySyntax, RawFloatSyntax,
    RawIntegerSyntax, RawMapKeyCompletion, RawMapKeySyntax, RawMapSyntax, RawObjectFieldSyntax,
    RawObjectSyntax, RawOneOfSyntax, RawSyntax, RawSyntaxEntry, RawUnknownFields,
    SegmentBoundary, SegmentedCandidate, SessionController, StatusBarRegistry, ToolRegistry,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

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
            keys = configured_keys_for_root(scope, &parent).await;
        }
    }
    path_candidates(&catalog, context, &keys)
}

/// Resolves released configured map keys for an opted-in root map: workspace-scoped when an
/// attached session is present (fail-closed without cross-session fallback), or global when no
/// session is attached (`CCM-API-04`).
async fn configured_keys_for_root(scope: &Scope, root: &[String]) -> Vec<String> {
    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
        return Vec::new();
    };
    let session_id = scope
        .service::<CommandContext>()
        .and_then(|ctx| ctx.session_id.clone());
    let candidates = if let Some(session_id) = session_id {
        let Some(canonical_cwd) = workspace::active_workspace_cwd(scope, Some(&session_id)).await
        else {
            return Vec::new();
        };
        editor
            .complete_path_scoped(root, ConfigScope::Workspace { canonical_cwd })
            .await
            .ok()
    } else {
        editor.complete_path(root).await.ok()
    };
    candidates
        .into_iter()
        .flatten()
        .find(|candidate| candidate.path.segments() == root)
        .map_or_else(Vec::new, |candidate| candidate.configured_keys)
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
    let Some(key) = selected_path(context) else { return Vec::new() };
    let Ok(path) = parse_editor_path(key) else { return Vec::new() };
    let nodes = resolve(&catalog, path.segments());
    if nodes.is_empty() {
        return Vec::new();
    }
    let resolver = DynamicValueResolver::new(scope, context, path.segments()).await;
    let syntax = match nodes.as_slice() {
        [syntax] => resolver.project(*syntax),
        _ => RawSyntax::OneOf(RawOneOfSyntax {
            alternatives: nodes.into_iter().map(|node| resolver.project(node)).collect(),
            rule: None,
        }),
    };
    let mut sources = raw_syntax_entries([(key.to_owned(), syntax)]);
    let Some(marker) = &context.raw_root_key else { return sources };
    if marker.source_key != CONFIG_VALUES_SOURCE || marker.key_argument != "path"
        || selected_path(context) != Some(marker.key_value.as_str()) { return sources; }
    let Ok(marker_path) = parse_editor_path(&marker.key_value) else { return sources };
    if opted_root(&catalog, marker_path.segments()).is_none() { return sources; }
    let configured = configured_keys_for_root(scope, marker_path.segments()).await;
    if let Some(entry) = sources.first_mut().and_then(|source| source.entries.first_mut()) {
        entry.configured_keys = configured;
    }
    sources
}

struct DynamicValueResolver {
    values: BTreeMap<u8, Vec<CommandCandidateValue>>,
}

impl DynamicValueResolver {
    fn key(kind: ValueCompletion) -> u8 {
        match kind {
            ValueCompletion::Providers => 0,
            ValueCompletion::PhysicalProviders => 1,
            ValueCompletion::Models => 2,
            ValueCompletion::ModelSpecs => 3,
            ValueCompletion::ThinkingLevels => 4,
            ValueCompletion::Roles => 5,
            ValueCompletion::Tools => 6,
            ValueCompletion::CompactionStrategies => 7,
            ValueCompletion::Sessions => 8,
            ValueCompletion::StatusVariables => 9,
            ValueCompletion::NotificationKinds => 10,
            ValueCompletion::FilePaths => 11,
            ValueCompletion::DirectoryPaths => 12,
        }
    }

    fn collect_needed(syntax: InputSyntax, out: &mut BTreeSet<u8>, kinds: &mut Vec<ValueCompletion>) {
        match syntax {
            InputSyntax::SuggestedString { completion, .. } => {
                if out.insert(Self::key(completion)) {
                    kinds.push(completion);
                }
            }
            InputSyntax::Array(node) => Self::collect_needed(node.items, out, kinds),
            InputSyntax::Map(node) => Self::collect_needed(node.value, out, kinds),
            InputSyntax::Object(node) => {
                for field in node.fields {
                    Self::collect_needed(field.syntax, out, kinds);
                }
            }
            InputSyntax::OneOf(node) => {
                for alt in node.alternatives {
                    Self::collect_needed(*alt, out, kinds);
                }
            }
            _ => {}
        }
    }

    async fn new(scope: &Scope, context: &CommandInputContext, path: &[String]) -> Self {
        let mut needed_keys = BTreeSet::new();
        let mut needed = Vec::new();
        let catalog = input_catalog(scope).await;
        for node in resolve(&catalog, path) {
            Self::collect_needed(node, &mut needed_keys, &mut needed);
        }
        let mut values = BTreeMap::new();
        if needed.is_empty() {
            return Self { values };
        }
        let active_prefix = active_raw_string_prefix(context.active.as_deref().unwrap_or(""));
        let session_cwd = if needed
            .iter()
            .any(|k| matches!(k, ValueCompletion::FilePaths | ValueCompletion::DirectoryPaths))
        {
            let sid = scope
                .service::<CommandContext>()
                .and_then(|ctx| ctx.session_id.clone());
            workspace::active_workspace_cwd(scope, sid.as_ref()).await
        } else {
            None
        };
        for kind in needed {
            let resolved = resolve_dynamic_values(
                scope,
                path,
                kind,
                &active_prefix,
                session_cwd.as_deref(),
            )
            .await;
            values.insert(Self::key(kind), resolved);
        }
        Self { values }
    }

    fn project(&self, syntax: InputSyntax) -> RawSyntax {
        match syntax {
            InputSyntax::SuggestedString { rule, completion } => RawSyntax::DynamicString {
                rule,
                values: self
                    .values
                    .get(&Self::key(completion))
                    .cloned()
                    .unwrap_or_default(),
            },
            InputSyntax::Array(node) => RawSyntax::Array(RawArraySyntax {
                items: Box::new(self.project(node.items)),
                min_items: node.min_items,
                max_items: node.max_items,
                unique: node.unique,
                rule: node.rule,
            }),
            InputSyntax::Map(node) => RawSyntax::Map(RawMapSyntax {
                key: RawMapKeySyntax { non_empty: node.key.non_empty, rule: node.key.rule },
                value: Box::new(self.project(node.value)),
                key_completion: match node.key_completion {
                    MapKeyCompletion::None => RawMapKeyCompletion::None,
                    MapKeyCompletion::ConfiguredIds => RawMapKeyCompletion::ConfiguredIds,
                },
                rule: node.rule,
            }),
            InputSyntax::Object(node) => RawSyntax::Object(RawObjectSyntax {
                fields: node.fields.iter().map(|field| RawObjectFieldSyntax {
                    name: field.name,
                    required: field.required,
                    syntax: self.project(field.syntax),
                }).collect(),
                unknown_fields: match node.unknown_fields {
                    UnknownFields::Reject => RawUnknownFields::Reject,
                    UnknownFields::Ignore => RawUnknownFields::Ignore,
                    UnknownFields::OwnerSpecific(rule) => RawUnknownFields::OwnerSpecific(rule),
                },
                rule: node.rule,
            }),
            InputSyntax::OneOf(node) => RawSyntax::OneOf(RawOneOfSyntax {
                alternatives: node.alternatives.iter().copied().map(|n| self.project(n)).collect(),
                rule: node.rule,
            }),
            other => raw_syntax(other),
        }
    }
}

fn active_raw_string_prefix(active: &str) -> String {
    let bytes = active.as_bytes();
    let mut in_quote: Option<u8> = None;
    let mut quote_start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match in_quote {
            Some(b'"') if b == b'\\' && i + 1 < bytes.len() => {
                i += 2;
                continue;
            }
            Some(q) if b == q => {
                in_quote = None;
            }
            None if b == b'"' || b == b'\'' => {
                in_quote = Some(b);
                quote_start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if in_quote.is_some() {
        return active.get(quote_start..).unwrap_or("").to_string();
    }
    active
        .rsplit(|ch: char| ch.is_whitespace() || matches!(ch, '[' | '{' | ',' | '=' | ']'))
        .next()
        .unwrap_or("")
        .to_string()
}

const MAX_FS_COMPLETION_ENTRIES: usize = 256;

fn process_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn fs_path_is_sep(ch: char, windows_style: bool) -> bool {
    ch == '/' || (windows_style && ch == '\\')
}

fn fs_is_windows_drive_absolute(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

fn list_fs_candidates(
    base_dir: Option<&Path>,
    raw_prefix: &str,
    dirs_only: bool,
) -> Vec<CommandCandidateValue> {
    let home = process_home_dir();
    list_fs_candidates_with(
        base_dir,
        home.as_deref(),
        raw_prefix,
        dirs_only,
        std::path::MAIN_SEPARATOR,
    )
}

fn list_fs_candidates_with(
    base_dir: Option<&Path>,
    home_dir: Option<&Path>,
    raw_prefix: &str,
    dirs_only: bool,
    sep: char,
) -> Vec<CommandCandidateValue> {
    let windows_style = sep == '\\';
    let (display_dir_prefix, fs_dir, basename_prefix) =
        if let Some(rest) = raw_prefix
            .strip_prefix("~/")
            .or_else(|| windows_style.then(|| raw_prefix.strip_prefix("~\\")).flatten())
        {
            let Some(home) = home_dir else {
                return Vec::new();
            };
            let leading = &raw_prefix[..2];
            match rest.rfind(|c| fs_path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &rest[..=idx];
                    (format!("{leading}{rel_dir}"), home.join(rel_dir), &rest[idx + 1..])
                }
                None => (leading.to_string(), home.to_path_buf(), rest),
            }
        } else if raw_prefix == "~" {
            if home_dir.is_some() {
                let value = format!("~{sep}");
                return vec![CommandCandidateValue {
                    label: value.clone(),
                    value,
                    description: "Home directory".to_string(),
                }];
            }
            return Vec::new();
        } else if raw_prefix.starts_with('/')
            || (windows_style
                && (fs_is_windows_drive_absolute(raw_prefix) || raw_prefix.starts_with("\\\\")))
        {
            let idx = raw_prefix
                .rfind(|c| fs_path_is_sep(c, windows_style))
                .unwrap_or(0);
            let dir_str = &raw_prefix[..=idx];
            (dir_str.to_string(), PathBuf::from(dir_str), &raw_prefix[idx + 1..])
        } else {
            let (root, fell_back_to_home) = match (base_dir, home_dir) {
                (Some(dir), _) => (dir, false),
                (None, Some(home)) => (home, true),
                (None, None) => return Vec::new(),
            };
            match raw_prefix.rfind(|c| fs_path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &raw_prefix[..=idx];
                    (rel_dir.to_string(), root.join(rel_dir), &raw_prefix[idx + 1..])
                }
                None if raw_prefix.is_empty() && fell_back_to_home => {
                    (format!("~{sep}"), root.to_path_buf(), "")
                }
                None => (String::new(), root.to_path_buf(), raw_prefix),
            }
        };

    let Ok(read_dir) = std::fs::read_dir(&fs_dir) else {
        return Vec::new();
    };
    let show_hidden = basename_prefix.starts_with('.');
    let mut entries: Vec<(bool, String)> = Vec::new();
    for entry in read_dir.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.chars().any(char::is_control) {
            continue;
        }
        if !show_hidden && name.starts_with('.') {
            continue;
        }
        if !name.starts_with(basename_prefix) {
            continue;
        }
        // Follow symlinks so symlinked directories like macOS `/tmp -> private/tmp` are included.
        let is_dir = std::fs::metadata(entry.path())
            .map(|m| m.is_dir())
            .unwrap_or(false);
        if dirs_only && !is_dir {
            continue;
        }
        entries.push((is_dir, name));
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    entries.truncate(MAX_FS_COMPLETION_ENTRIES);
    entries
        .into_iter()
        .map(|(is_dir, name)| {
            let value = if is_dir {
                format!("{display_dir_prefix}{name}{sep}")
            } else {
                format!("{display_dir_prefix}{name}")
            };
            CommandCandidateValue {
                label: value.clone(),
                value,
                description: if is_dir { "Directory" } else { "File" }.to_string(),
            }
        })
        .collect()
}

async fn resolve_dynamic_values(
    scope: &Scope,
    path: &[String],
    kind: ValueCompletion,
    active_prefix: &str,
    session_cwd: Option<&Path>,
) -> Vec<CommandCandidateValue> {
    match kind {
        ValueCompletion::Providers => {
            let Some(registry) = scope.service::<ProviderRegistry>() else {
                return Vec::new();
            };
            let mut out = BTreeMap::new();
            for (id, _) in registry.enabled_providers() {
                out.insert(id, "Physical provider");
            }
            for id in registry.virtual_ids() {
                out.entry(id).or_insert("Virtual provider group");
            }
            out.into_iter()
                .map(|(id, desc)| CommandCandidateValue {
                    label: id.clone(),
                    value: id,
                    description: desc.to_string(),
                })
                .collect()
        }
        ValueCompletion::PhysicalProviders => {
            let Some(registry) = scope.service::<ProviderRegistry>() else {
                return Vec::new();
            };
            let mut ids: Vec<String> = registry
                .enabled_providers()
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            ids.sort();
            ids.dedup();
            ids.into_iter()
                .map(|id| CommandCandidateValue {
                    label: id.clone(),
                    value: id,
                    description: "Physical provider".to_string(),
                })
                .collect()
        }
        ValueCompletion::Models => {
            let Some(registry) = scope.service::<ProviderRegistry>() else {
                return Vec::new();
            };
            let snapshot = registry.model_catalog_snapshot();
            // Scope to the specific physical member if editing llm_balancer.providers.<g>.models.<a>.<member>.
            let member_filter = (path.len() >= 6
                && path[0] == "llm_balancer"
                && path[1] == "providers"
                && path[3] == "models")
                .then(|| path[5].as_str())
                .filter(|member| snapshot.providers.iter().any(|p| p.provider_id == *member));
            let mut models: BTreeMap<String, (Option<String>, Vec<String>)> = BTreeMap::new();
            for provider in &snapshot.providers {
                if let Some(member) = member_filter {
                    if provider.provider_id != member {
                        continue;
                    }
                }
                for model in &provider.models {
                    let entry = models
                        .entry(model.id.clone())
                        .or_insert_with(|| (model.display_name.clone(), Vec::new()));
                    if !entry.1.contains(&provider.provider_id) {
                        entry.1.push(provider.provider_id.clone());
                    }
                }
            }
            models
                .into_iter()
                .map(|(id, (display, providers))| {
                    let label = display
                        .filter(|d| !d.trim().is_empty() && d != &id)
                        .map_or_else(|| id.clone(), |d| format!("{id} ({d})"));
                    CommandCandidateValue {
                        value: id,
                        label,
                        description: format!("Provider: {}", providers.join(", ")),
                    }
                })
                .collect()
        }
        ValueCompletion::ModelSpecs => {
            let mut catalog = scope
                .service::<ProviderRegistry>()
                .map(|registry| {
                    let snapshot = registry.model_catalog_snapshot();
                    model_catalog_completion_candidates(&snapshot)
                })
                .unwrap_or_default();
            if let Some(controller) = scope.service::<dyn SessionController>() {
                let presets = controller.available_model_presets();
                append_model_preset_candidates(&mut catalog, &presets);
            }
            let expand_all_levels =
                active_prefix.contains(':') || catalog.specs.len() <= 256;
            let mut out = Vec::new();
            let mut seen = BTreeSet::new();
            for candidate in catalog.specs {
                if !expand_all_levels
                    && !candidate.value.starts_with('@')
                    && !candidate.value.ends_with('/')
                    && !candidate.value.ends_with(":default")
                {
                    continue;
                }
                if !candidate.value.starts_with(active_prefix) {
                    continue;
                }
                if seen.insert(candidate.value.clone()) {
                    out.push(CommandCandidateValue {
                        value: candidate.value,
                        label: candidate.label,
                        description: candidate.description,
                    });
                    if out.len() >= 256 {
                        break;
                    }
                }
            }
            out
        }
        ValueCompletion::ThinkingLevels => {
            let omit_auto_default = path
                .last()
                .is_some_and(|segment| segment == "thinking_levels");
            let mut levels: Vec<(String, &'static str)> = Vec::new();
            if !omit_auto_default {
                levels.push(("default".to_string(), "Use provider/model default thinking"));
                levels.push(("auto".to_string(), "Automatic thinking level"));
            }
            for level in ["none", "minimal", "low", "medium", "high", "xhigh", "max"] {
                levels.push((level.to_string(), "Built-in thinking level"));
            }
            if let Some(registry) = scope.service::<ProviderRegistry>() {
                let snapshot = registry.model_catalog_snapshot();
                for provider in &snapshot.providers {
                    for model in &provider.models {
                        if let Some(advertised) = &model.thinking_levels {
                            for level in advertised {
                                let token = level.as_str();
                                if omit_auto_default && matches!(token, "default" | "auto") {
                                    continue;
                                }
                                if !levels.iter().any(|(existing, _)| existing == token) {
                                    levels.push((token.to_string(), "Catalog thinking level"));
                                }
                            }
                        }
                    }
                }
            }
            levels
                .into_iter()
                .map(|(value, desc)| CommandCandidateValue {
                    label: value.clone(),
                    value,
                    description: desc.to_string(),
                })
                .collect()
        }
        ValueCompletion::Roles => {
            let Some(controller) = scope.service::<dyn SessionController>() else {
                return Vec::new();
            };
            controller
                .available_all_roles()
                .into_iter()
                .map(|role| CommandCandidateValue {
                    label: role.name.clone(),
                    value: role.name,
                    description: role.description,
                })
                .collect()
        }
        ValueCompletion::Tools => {
            let Some(registry) = scope.service::<ToolRegistry>() else {
                return Vec::new();
            };
            let mut defs = registry.definitions(None);
            defs.sort_by(|a, b| a.name.cmp(&b.name));
            defs.into_iter()
                .map(|def| CommandCandidateValue {
                    label: def.name.clone(),
                    value: def.name,
                    description: def
                        .description
                        .lines()
                        .next()
                        .unwrap_or("Registered tool")
                        .to_string(),
                })
                .collect()
        }
        ValueCompletion::CompactionStrategies => {
            let mut strategies = scope
                .service::<dyn ContextManager>()
                .map(|manager| manager.available_strategies())
                .unwrap_or_default();
            if strategies.is_empty() {
                if let Some(registry) = scope.service::<CommandRegistry>() {
                    if let Some(rcode_protocol::RegisteredCommand::Shared(cmd)) =
                        registry.get("/compact")
                    {
                        for source in cmd.completion_sources(scope) {
                            if source.key == "context.strategies" {
                                strategies.extend(
                                    source.candidates.into_iter().map(|c| c.value),
                                );
                            }
                        }
                    }
                }
            }
            strategies.sort();
            strategies.dedup();
            strategies
                .into_iter()
                .map(|name| CommandCandidateValue {
                    label: name.clone(),
                    value: name,
                    description: "Registered compaction strategy".to_string(),
                })
                .collect()
        }
        ValueCompletion::Sessions => {
            let Some(controller) = scope.service::<dyn SessionController>() else {
                return Vec::new();
            };
            let mut map: BTreeMap<String, Option<String>> = BTreeMap::new();
            if let Ok(active) = controller.list_active_sessions().await {
                for meta in active {
                    map.insert(meta.session_id.0, meta.title);
                }
            }
            if let Ok(stored) = controller.list_stored_sessions().await {
                for meta in stored {
                    map.entry(meta.session_id.0).or_insert(meta.title);
                }
            }
            map.into_iter()
                .map(|(id, title)| CommandCandidateValue {
                    label: id.clone(),
                    value: id,
                    description: title.unwrap_or_else(|| "Session".to_string()),
                })
                .collect()
        }
        ValueCompletion::StatusVariables => {
            let Some(registry) = scope.service::<StatusBarRegistry>() else {
                return Vec::new();
            };
            registry
                .declarations()
                .into_iter()
                .map(|decl| {
                    let placeholder = format!("{{{}}}", decl.key);
                    CommandCandidateValue {
                        label: placeholder.clone(),
                        value: placeholder,
                        description: decl.description.to_string(),
                    }
                })
                .collect()
        }
        ValueCompletion::NotificationKinds => operation_message_kinds::ALL
            .iter()
            .map(|kind| CommandCandidateValue {
                value: (*kind).to_string(),
                label: (*kind).to_string(),
                description: "Operation notification kind".to_string(),
            })
            .collect(),
        ValueCompletion::FilePaths => list_fs_candidates(session_cwd, active_prefix, false),
        ValueCompletion::DirectoryPaths => list_fs_candidates(session_cwd, active_prefix, true),
    }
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
        InputSyntax::SuggestedString { rule, .. } => RawSyntax::DynamicString {
            rule,
            values: Vec::new(),
        },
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

    #[test]
    fn resolve_dynamic_values_covers_thinking_notifications_and_fs_paths() {
        fn block_on<F: std::future::Future>(future: F) -> F::Output {
            let mut future = std::pin::pin!(future);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            match future.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(out) => out,
                std::task::Poll::Pending => panic!("unexpected pending future"),
            }
        }
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let dir = std::env::temp_dir().join(format!(
            "rcode-cfg-fs-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sub = dir.join("subdir");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(dir.join("alpha.toml"), "").unwrap();
        std::fs::write(dir.join(".hidden"), "").unwrap();

        let thinking_default = block_on(resolve_dynamic_values(
            &scope,
            &["agent_runtime".into(), "default_thinking_level".into()],
            ValueCompletion::ThinkingLevels,
            "",
            None,
        ));
        assert!(thinking_default.iter().any(|c| c.value == "default"));
        assert!(thinking_default.iter().any(|c| c.value == "high"));

        let thinking_manual = block_on(resolve_dynamic_values(
            &scope,
            &["llm_providers".into(), "providers".into(), "p".into(), "models".into(), "thinking_levels".into()],
            ValueCompletion::ThinkingLevels,
            "",
            None,
        ));
        assert!(!thinking_manual.iter().any(|c| c.value == "default" || c.value == "auto"));
        assert!(thinking_manual.iter().any(|c| c.value == "high"));

        let kinds = block_on(resolve_dynamic_values(
            &scope,
            &["frontend".into(), "cli".into(), "hidden_notifications".into()],
            ValueCompletion::NotificationKinds,
            "",
            None,
        ));
        assert!(kinds.iter().any(|c| c.value == "config.set"));

        let files = list_fs_candidates(Some(&dir), "", false);
        assert!(files.iter().any(|c| c.value == "subdir/"));
        assert!(files.iter().any(|c| c.value == "alpha.toml"));
        assert!(!files.iter().any(|c| c.value == ".hidden"));

        let dirs_only = list_fs_candidates(Some(&dir), "", true);
        assert_eq!(dirs_only.len(), 1);
        assert_eq!(dirs_only[0].value, "subdir/");

        #[cfg(unix)]
        {
            let target = dir.join("symlink_target");
            std::fs::create_dir_all(&target).unwrap();
            std::os::unix::fs::symlink(&target, dir.join("linked_dir")).unwrap();
            let with_sym = list_fs_candidates(Some(&dir), "", true);
            assert!(with_sym.iter().any(|c| c.value == "linked_dir/"), "{with_sym:?}");
        }

        let home_fallback = list_fs_candidates_with(None, Some(&dir), "", true, '/');
        assert!(home_fallback.iter().any(|c| c.value == "~/subdir/"), "{home_fallback:?}");

        let hidden = list_fs_candidates(Some(&dir), ".", false);
        assert!(hidden.iter().any(|c| c.value == ".hidden"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
