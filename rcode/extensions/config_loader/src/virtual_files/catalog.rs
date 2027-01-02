//! Safe public metadata, persistence-sensitivity classification, and released-value projection
//! for the `config://` virtual file provider (`CFG-API-11`, `CQC-API-02`, `CQC-ACC-16`).
//!
//! Metadata queries read only the verified public `BindingGraph` and never invoke a presentation
//! callback or evaluate a fact. Value projection captures one accepted snapshot/proof/pending
//! identity under the loader guard (via the transaction bridge) and renders one canonical
//! `PresentationBatch` outside the lock, using only released `effective`/`pending` disclosures.

use super::{VirtualFileRouteKind, VirtualFileTokenKind};
use crate::provenance::AcceptedProof;
use crate::{LoaderCore, Scope};
use rcode_config_contract::{
    parse_editor_path, BindingGraph, BindingRegistry, Disclosure, DisplayRole, EffectiveOrigin,
    FieldScope, FieldSourceEvidence, GuideSource, InputSyntax, MapKeyCompletion,
    PersistenceSensitivity, PresentationBatch, PresentationEvidence, PresentationInput,
    PresentationMetadata, PresentationRequest, PresentationView, ProtectedPath,
    ProtectedPathSegment, SafeDisplayValue, UnknownFields,
};
use rcode_core::ConfigPath;
use rcode_protocol::{StatusValueDemand, StatusValueKind, StatusVariableDeclaration};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Fixed value-free failure of one catalog operation (`CFG-API-11`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CatalogError {
    /// The public binding graph is unavailable or failed verification.
    Graph,
    /// The accepted snapshot/proof identity could not be captured.
    Unavailable,
}

/// Persistence-sensitivity classification for one requested key and released value (`CQC-ACC-16`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SensitivityClass {
    /// Target path and every projected value-bearing leaf are proven `Ordinary`.
    Ordinary,
    /// Unknown, unowned, incomplete, or unproven shape; never readable.
    Unknown,
    /// `Sensitive`/`Credential` target, enclosing prefix, public descendant, or projected leaf.
    WriteOnly,
}

/// One accepted projection identity captured under the loader transaction guard.
pub(super) struct CapturedValue {
    pub(super) metadata: PresentationMetadata,
    pub(super) snapshot: Arc<rcode_core::ConfigSnapshot>,
    pub(super) pending_paths: Vec<ConfigPath>,
    pub(super) proof: Option<AcceptedProof>,
}

/// Result of unlocked released-value rendering for one exact key.
pub(super) struct RenderedValue {
    /// Released canonical typed value; present only when classification is `Ordinary` and proven.
    pub(super) value: Option<SafeDisplayValue>,
    /// Released pending activation disclosure: `Some(true)` for a disclosed pending value,
    /// `Some(false)` for a released absence of pending difference, `None` when withheld.
    pub(super) pending: Option<bool>,
    /// Released effective-origin provenance from `row.effective_origin` (`CQC-ACC-48`).
    pub(super) effective_origin: Disclosure<EffectiveOrigin>,
    /// Final persistence-sensitivity classification (never exposes a value).
    pub(super) sensitivity: SensitivityClass,
}

/// Verifies the public binding graph for the optional root registry (`CQC-API-02`).
pub(super) fn verify_bindings(
    registry: Option<&BindingRegistry>,
) -> Result<BindingGraph, CatalogError> {
    match registry {
        Some(registry) => registry.verify().map_err(|_| CatalogError::Graph),
        None => BindingRegistry::new().verify().map_err(|_| CatalogError::Graph),
    }
}

/// Renders exact key segments in canonical TOML dotted form (`CFG-API-11`).
pub(super) fn render_canonical_segments(segments: &[String]) -> String {
    canonical_dotted(segments)
}

/// Renders exact key path segments canonically: bare only when nonempty and every byte is ASCII
/// alphanumeric, `_`, or `-`; otherwise one TOML basic-quoted key with standard escaping.
pub(super) fn canonical_dotted<S: AsRef<str>>(segments: &[S]) -> String {
    let mut rendered = String::new();
    for (index, segment) in segments.iter().enumerate() {
        if index > 0 {
            rendered.push('.');
        }
        render_canonical_segment(&mut rendered, segment.as_ref());
    }
    rendered
}

fn render_canonical_segment(output: &mut String, segment: &str) {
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
            character
                if character.is_control()
                    || matches!(character, '\u{2028}' | '\u{2029}') =>
            {
                let codepoint = character as u32;
                if codepoint <= 0xffff {
                    output.push_str(&format!("\\u{codepoint:04X}"));
                } else {
                    output.push_str(&format!("\\U{codepoint:08X}"));
                }
            }
            character => output.push(character),
        }
    }
    output.push('"');
}

/// Whether one decoded public path segment is nonblank and control-free (`CFG-API-11`).
pub(super) fn valid_public_segment(segment: &str) -> bool {
    !segment.trim().is_empty() && !segment.chars().any(char::is_control)
}

/// Parses one canonical TOML dotted key/prefix; rejects blank segments, control characters,
/// noncanonical quote aliases, whitespace, and noncanonical routes (`CFG-API-11`).
pub(super) fn parse_canonical_key(raw: &str) -> Option<ConfigPath> {
    let path = parse_editor_path(raw).ok()?;
    if !path
        .segments()
        .iter()
        .all(|segment| valid_public_segment(segment))
    {
        return None;
    }
    (render_canonical_segments(path.segments()) == raw).then_some(path)
}

/// Parses one nonempty canonical TOML dotted prefix into exact decoded segments.
pub(super) fn parse_canonical_prefix(raw: &str) -> Option<Vec<String>> {
    parse_canonical_key(raw).map(|path| path.segments().to_vec())
}

fn exact_metadata_at(
    graph: &BindingGraph,
    selected: &[String],
) -> Option<PresentationMetadata> {
    graph
        .select_presentation_metadata(selected)
        .into_iter()
        .find(|metadata| {
            metadata.key().path().segments().len() == selected.len()
                && metadata
                    .key()
                    .path()
                    .segments()
                    .iter()
                    .zip(selected)
                    .all(|(declared, segment)| *declared == segment.as_str())
        })
}

pub(super) fn metadata_at(graph: &BindingGraph, path: &ConfigPath) -> Option<PresentationMetadata> {
    exact_metadata_at(graph, path.segments())
}

/// Whether the exact decoded path is a verified public presentation key (`CFG-API-11`).
pub(super) fn has_exact_public_key(graph: &BindingGraph, segments: &[String]) -> bool {
    exact_metadata_at(graph, segments).is_some()
}

/// Deterministic JSON array of verified public `{key,path,description}` metadata under `prefix`,
/// sorted by `(canonical path, key name)` (`CFG-API-11`).
pub(super) fn groups_json(graph: &BindingGraph, prefix: &[String]) -> String {
    let mut entries: Vec<(String, &'static str, &'static str)> = graph
        .select_presentation_metadata(prefix)
        .into_iter()
        .map(|metadata| {
            let path = canonical_dotted(metadata.key().path().segments());
            (path, metadata.key().name(), metadata.description())
        })
        .collect();
    entries.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| left.1.cmp(right.1))
    });
    let array = entries
        .into_iter()
        .map(|(path, key, description)| {
            serde_json::json!({
                "key": key,
                "path": path,
                "description": description,
            })
        })
        .collect::<Vec<_>>();
    serde_json::Value::Array(array).to_string()
}

/// Deterministic JSON definitions entry for one exact canonical key, or `None` when no verified
/// public presentation metadata exists for it (`CFG-API-11`).
pub(super) fn definition_json(graph: &BindingGraph, path: &ConfigPath) -> Option<String> {
    let metadata = metadata_at(graph, path)?;
    let syntax = metadata.syntax().map(syntax_json).unwrap_or_else(|| "null".into());
    let has_guide = metadata.guide().is_some() || !metadata.guide_sources().is_empty();
    let guide_uri = has_guide.then(|| {
        format!(
            "config://guides/{}",
            canonical_dotted(metadata.key().path().segments())
        )
    });
    let guide_field = match guide_uri {
        Some(uri) => format!(",\"guide_uri\":{}", json_value(&uri)),
        None => String::new(),
    };
    let scope_name = match graph.field_scope(path) {
        Some(FieldScope::Workspace) => "workspace",
        Some(FieldScope::Global) | None => "global",
    };
    Some(format!(
        "{{\"key\":{},\"path\":{},\"description\":{},\"scope\":{},\"syntax\":{}{}}}",
        json_value(metadata.key().name()),
        json_value(&canonical_dotted(path.segments())),
        json_value(metadata.description()),
        json_value(scope_name),
        syntax,
        guide_field,
    ))
}

/// Verified guide declaration for one exact verified public presentation key (`CFG-API-11`).
pub(super) struct GuideSpec {
    pub(super) static_guide: Option<&'static str>,
    pub(super) sources: &'static [GuideSource],
}

/// Public Protocol registry metadata resolved only for declared guide sources (`CFG-API-11`,
/// `CQC-API-02`).
#[derive(Default)]
pub(super) struct PublicGuideSources {
    pub(super) status_variables: Vec<StatusVariableDeclaration>,
    pub(super) tool_names: Vec<String>,
    pub(super) virtual_prefixes: Vec<String>,
}

/// Canonical paths of all verified public presentation keys that currently expose a guide
/// (static guidance or declared guide sources), used to bound guide token cache entries to
/// current public metadata (`CFG-API-11`).
pub(super) fn guide_keys(graph: &BindingGraph) -> Vec<String> {
    graph
        .select_presentation_metadata(&[])
        .into_iter()
        .filter(|metadata| metadata.guide().is_some() || !metadata.guide_sources().is_empty())
        .map(|metadata| canonical_dotted(metadata.key().path().segments()))
        .collect()
}

/// Exact verified guide declaration for one canonical key, or `None` when the key is absent,
/// unregistered, nonpublic, or has neither static guidance nor declared guide sources.
pub(super) fn guide_spec(graph: &BindingGraph, path: &ConfigPath) -> Option<GuideSpec> {
    let metadata = metadata_at(graph, path)?;
    let static_guide = metadata.guide();
    let sources = metadata.guide_sources();
    if static_guide.is_none() && sources.is_empty() {
        return None;
    }
    Some(GuideSpec {
        static_guide,
        sources,
    })
}

/// Composes the static guide (if any) followed by deterministic, Markdown/terminal-escaped
/// appendices resolved only from the declared closed guide sources (`CFG-API-11`, `CFG-ACC-43`).
pub(super) fn compose_guide(spec: &GuideSpec, public: &PublicGuideSources) -> String {
    let mut sections = Vec::new();
    if let Some(static_guide) = spec.static_guide {
        sections.push(static_guide.to_string());
    }
    let mut status_variables = false;
    let mut tool_names = false;
    let mut virtual_prefixes = false;
    for source in spec.sources {
        match *source {
            GuideSource::StatusVariables if !status_variables => {
                status_variables = true;
                sections.push(status_variables_markdown(&public.status_variables));
            }
            GuideSource::ToolNames if !tool_names => {
                tool_names = true;
                sections.push(tool_names_markdown(&public.tool_names));
            }
            GuideSource::VirtualPrefixes if !virtual_prefixes => {
                virtual_prefixes = true;
                sections.push(virtual_prefixes_markdown(&public.virtual_prefixes));
            }
            _ => {}
        }
    }
    sections.join("\n\n")
}

fn status_variables_markdown(declarations: &[StatusVariableDeclaration]) -> String {
    let mut out = String::from("## Registered status variables\n\n");
    let mut sorted = declarations.to_vec();
    sorted.sort_by(|left, right| left.key.cmp(right.key));
    if sorted.is_empty() {
        out.push_str("No public status variables are registered.\n");
        return out;
    }
    out.push_str("| Key | Kind | Demand | Description |\n");
    out.push_str("| --- | --- | --- | --- |\n");
    for declaration in sorted {
        out.push_str("| ");
        out.push_str(&markdown_table_code_span(declaration.key));
        out.push_str(" | ");
        out.push_str(&markdown_code_span(status_kind_name(declaration.kind)));
        out.push_str(" | ");
        out.push_str(&status_demand_markdown(declaration.demand));
        out.push_str(" | ");
        out.push_str(&markdown_escape_text(declaration.description));
        out.push_str(" |\n");
    }
    out
}

fn status_kind_name(kind: StatusValueKind) -> &'static str {
    match kind {
        StatusValueKind::Count => "count",
        StatusValueKind::Duration => "duration",
        StatusValueKind::Ratio => "ratio",
        StatusValueKind::Timestamp => "timestamp",
        StatusValueKind::Text => "text",
    }
}

fn status_demand_markdown(demand: StatusValueDemand) -> String {
    let mut fields = Vec::new();
    if demand.session_metadata {
        fields.push("session_metadata");
    }
    if demand.session_activity {
        fields.push("session_activity");
    }
    if demand.background_busy_count {
        fields.push("background_busy_count");
    }
    if demand.primary_model {
        fields.push("primary_model");
    }
    if demand.config_version {
        fields.push("config_version");
    }
    if demand.live_session_count {
        fields.push("live_session_count");
    }
    if demand.turn_metrics_summary {
        fields.push("turn_metrics_summary");
    }
    if demand.context {
        fields.push("context");
    }
    if demand.paths {
        fields.push("paths");
    }
    if fields.is_empty() {
        "none".to_string()
    } else {
        fields
            .into_iter()
            .map(markdown_code_span)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn tool_names_markdown(names: &[String]) -> String {
    let mut out = String::from("## Registered tool names\n\n");
    let mut sorted: Vec<&str> = names.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.is_empty() {
        out.push_str("No public tool names are registered.\n");
        return out;
    }
    for name in sorted {
        out.push_str("- ");
        out.push_str(&markdown_code_span(name));
        out.push('\n');
    }
    out
}

fn virtual_prefixes_markdown(prefixes: &[String]) -> String {
    let mut out = String::from("## Registered virtual file prefixes\n\n");
    let mut sorted: Vec<&str> = prefixes.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.is_empty() {
        out.push_str("No public virtual file prefixes are registered.\n");
        return out;
    }
    for prefix in sorted {
        out.push_str("- ");
        out.push_str(&markdown_code_span(prefix));
        out.push('\n');
    }
    out
}

fn encode_control_characters(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
            out.push_str("\\u{");
            out.push_str(&format!("{:x}", character as u32));
            out.push('}');
        } else {
            out.push(character);
        }
    }
    out
}

fn markdown_escape_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
            out.push_str("\\u{");
            out.push_str(&format!("{:x}", character as u32));
            out.push('}');
        } else {
            if matches!(
                character,
                '\\' | '`' | '*' | '_' | '{' | '}' | '[' | ']' | '(' | ')' | '#' | '+'
                    | '-' | '.' | '!' | '|' | '>' | '<' | '~' | '&'
            ) {
                out.push('\\');
            }
            out.push(character);
        }
    }
    out
}

fn markdown_code_span(value: &str) -> String {
    let sanitized = encode_control_characters(value);
    markdown_code_span_text(&sanitized)
}

fn markdown_table_code_span(value: &str) -> String {
    let sanitized = encode_control_characters(value);
    let mut escaped = String::with_capacity(sanitized.len());
    for character in sanitized.chars() {
        if character == '|' {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    markdown_code_span_text(&escaped)
}

fn markdown_code_span_text(sanitized: &str) -> String {
    if sanitized.is_empty() {
        return "` `".to_string();
    }
    let longest_run = sanitized
        .split(|character| character != '`')
        .map(str::len)
        .max()
        .unwrap_or(0);
    let fence = "`".repeat(longest_run + 1);
    let needs_padding = sanitized.starts_with('`')
        || sanitized.ends_with('`')
        || (sanitized.starts_with(' ') && sanitized.ends_with(' '));
    if needs_padding {
        format!("{fence} {sanitized} {fence}")
    } else {
        format!("{fence}{sanitized}{fence}")
    }
}

fn json_value<T: serde::Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).expect("static syntax is serializable")
}

// CFG-API-11: preserve the specified field order as well as recursive static shape.
fn syntax_json(syntax: InputSyntax) -> String {
    match syntax {
        InputSyntax::Bool => "{\"kind\":\"bool\"}".into(),
        InputSyntax::String => "{\"kind\":\"string\"}".into(),
        InputSyntax::Enum(values) => format!("{{\"kind\":\"enum\",\"values\":{}}}", json_value(values)),
        InputSyntax::BoolArray => "{\"kind\":\"bool_array\"}".into(),
        InputSyntax::StringArray => "{\"kind\":\"string_array\"}".into(),
        InputSyntax::EnumArray(values) => format!("{{\"kind\":\"enum_array\",\"values\":{}}}", json_value(values)),
        InputSyntax::ConstrainedString(rule) => format!("{{\"kind\":\"constrained_string\",\"rule\":{}}}", json_value(rule)),
        InputSyntax::SuggestedString { rule, completion } => format!(
            "{{\"kind\":\"suggested_string\",\"rule\":{},\"completion\":{}}}",
            json_value(rule),
            json_value(completion.as_str())
        ),
        InputSyntax::Integer(node) => format!("{{\"kind\":\"integer\",\"min\":{},\"max\":{},\"rule\":{}}}", json_value(&node.min), json_value(&node.max), json_value(&node.rule)),
        InputSyntax::Float(node) => {
            let bound = |value: Option<&str>| value.map_or_else(|| "null".into(), |v| {
                json_value(&v.parse::<f64>().expect("verified finite decimal bound"))
            });
            format!("{{\"kind\":\"float\",\"min\":{},\"max\":{},\"finite\":{},\"rule\":{}}}", bound(node.min), bound(node.max), node.finite, json_value(&node.rule))
        }
        InputSyntax::Array(node) => format!("{{\"kind\":\"array\",\"items\":{},\"min_items\":{},\"max_items\":{},\"unique\":{},\"rule\":{}}}", syntax_json(node.items), json_value(&node.min_items), json_value(&node.max_items), node.unique, json_value(&node.rule)),
        InputSyntax::Object(node) => {
            let fields = node.fields.iter().map(|field| format!("{{\"name\":{},\"required\":{},\"syntax\":{}}}", json_value(field.name), field.required, syntax_json(field.syntax))).collect::<Vec<_>>().join(",");
            let unknown: String = match node.unknown_fields {
                UnknownFields::Reject => "\"reject\"".into(),
                UnknownFields::Ignore => "\"ignore\"".into(),
                UnknownFields::OwnerSpecific(rule) => format!("{{\"owner_specific\":{}}}", json_value(rule)),
            };
            format!("{{\"kind\":\"object\",\"fields\":[{}],\"unknown_fields\":{},\"rule\":{}}}", fields, unknown, json_value(&node.rule))
        }
        InputSyntax::Map(node) => {
            let completion = match node.key_completion {
                MapKeyCompletion::None => "none",
                MapKeyCompletion::ConfiguredIds => "configured_ids",
            };
            format!("{{\"kind\":\"map\",\"key\":{{\"non_empty\":{},\"rule\":{}}},\"value\":{},\"key_completion\":{},\"rule\":{}}}", node.key.non_empty, json_value(&node.key.rule), syntax_json(node.value), json_value(completion), json_value(&node.rule))
        }
        InputSyntax::OneOf(node) => {
            let alternatives = node.alternatives.iter().copied().map(syntax_json).collect::<Vec<_>>().join(",");
            format!("{{\"kind\":\"one_of\",\"alternatives\":[{}],\"rule\":{}}}", alternatives, json_value(&node.rule))
        }
    }
}

struct SensitivityLookup<'a> {
    registry: Option<&'a BindingRegistry>,
    cache: BTreeMap<Vec<String>, Option<PersistenceSensitivity>>,
}

impl<'a> SensitivityLookup<'a> {
    fn new(registry: Option<&'a BindingRegistry>) -> Self {
        Self {
            registry,
            cache: BTreeMap::new(),
        }
    }

    fn exact(&mut self, segments: &[String]) -> Option<PersistenceSensitivity> {
        if let Some(cached) = self.cache.get(segments) {
            return *cached;
        }
        let sensitivity = self.registry.and_then(|registry| {
            let path = ConfigPath::new(segments.iter().map(String::as_str)).ok()?;
            registry.persistence_sensitivity(&path).ok().flatten()
        });
        self.cache.insert(segments.to_vec(), sensitivity);
        sensitivity
    }

    fn path_or_ancestor_sensitive(&mut self, segments: &[String]) -> bool {
        for length in 1..=segments.len() {
            if matches!(
                self.exact(&segments[..length]),
                Some(
                    PersistenceSensitivity::Sensitive
                        | PersistenceSensitivity::Credential
                )
            ) {
                return true;
            }
        }
        false
    }
}

/// Classifies one requested key by exact target path, every ancestor prefix, every public
/// metadata key at or under the target, and (when rendered) the selected value shape
/// (`CFG-API-11`, `CQC-ACC-16`).
#[cfg(test)]
pub(super) fn target_sensitivity(
    graph: &BindingGraph,
    registry: Option<&BindingRegistry>,
    path: &ConfigPath,
) -> SensitivityClass {
    let mut lookup = SensitivityLookup::new(registry);
    classify_target(graph, &mut lookup, path)
}

/// Whether the exact target, any ancestor prefix, or any public metadata descendant is
/// hard-coded write-only (`Sensitive`/`Credential`).
#[cfg(test)]
pub(super) fn target_is_write_only(
    graph: &BindingGraph,
    registry: Option<&BindingRegistry>,
    path: &ConfigPath,
) -> bool {
    target_sensitivity(graph, registry, path) == SensitivityClass::WriteOnly
}

fn classify_target(
    graph: &BindingGraph,
    lookup: &mut SensitivityLookup<'_>,
    path: &ConfigPath,
) -> SensitivityClass {
    let segments = path.segments();
    if lookup.path_or_ancestor_sensitive(segments) {
        return SensitivityClass::WriteOnly;
    }
    for metadata in graph.select_presentation_metadata(segments) {
        let metadata_segments: Vec<String> = metadata
            .key()
            .path()
            .segments()
            .iter()
            .map(|segment| (*segment).to_string())
            .collect();
        if lookup.path_or_ancestor_sensitive(&metadata_segments) {
            return SensitivityClass::WriteOnly;
        }
    }
    for entry in graph.select_protected_entries(segments) {
        let Some(entry_segments) = protected_entry_segments(&entry.path) else {
            continue;
        };
        if lookup.path_or_ancestor_sensitive(&entry_segments) {
            return SensitivityClass::WriteOnly;
        }
    }
    match lookup.exact(segments) {
        Some(PersistenceSensitivity::Ordinary) => SensitivityClass::Ordinary,
        _ => SensitivityClass::Unknown,
    }
}

/// Exact addressable literal-key segments of one protected inventory entry; array boundaries are
/// unaddressable without inferring indices and are never invented (`CFG-API-11`).
fn protected_entry_segments(path: &ProtectedPath) -> Option<Vec<String>> {
    path.segments()
        .iter()
        .map(|segment| match segment {
            ProtectedPathSegment::Key(key) => Some(key.clone()),
            ProtectedPathSegment::Array => None,
        })
        .collect()
}

/// Validates that owner-rendered text is exactly one syntactically and semantically valid TOML
/// literal without executable-string checks, type inference, or reserialization (`CFG-API-11`).
fn valid_toml_literal(raw: &str) -> bool {
    if raw.parse::<toml_edit::Value>().is_err() {
        return false;
    }
    let Ok(document) = toml::from_str::<toml::Value>(&format!("value = {raw}")) else {
        return false;
    };
    let toml::Value::Table(table) = document else {
        return false;
    };
    table.len() == 1 && table.contains_key("value")
}

struct ShapeClassification {
    sensitive: bool,
    ordinary: bool,
}

fn classify_selected_shape(
    registry: Option<&BindingRegistry>,
    target: &ConfigPath,
    value: &SafeDisplayValue,
) -> ShapeClassification {
    let mut lookup = SensitivityLookup::new(registry);
    let mut classification = ShapeClassification {
        sensitive: false,
        ordinary: true,
    };
    let mut segments = target.segments().to_vec();
    classify_value(&mut lookup, &mut segments, value, &mut classification);
    classification
}

fn classify_value(
    lookup: &mut SensitivityLookup<'_>,
    segments: &mut Vec<String>,
    value: &SafeDisplayValue,
    classification: &mut ShapeClassification,
) {
    if lookup.path_or_ancestor_sensitive(segments) {
        classification.sensitive = true;
    }
    let exact_ordinary = matches!(
        lookup.exact(segments),
        Some(PersistenceSensitivity::Ordinary)
    );
    if let Some(entries) = value.table_entries() {
        if entries.is_empty() {
            classification.ordinary &= exact_ordinary;
            return;
        }
        for (key, child) in entries {
            segments.push(key.clone());
            classify_value(lookup, segments, child, classification);
            segments.pop();
        }
        return;
    }
    if let Some(items) = value.array_items() {
        let contains_nested = items
            .iter()
            .any(|item| item.table_entries().is_some() || item.array_items().is_some());
        if contains_nested {
            // Arrays containing nested containers or unaddressed elements are not proven ordinary.
            classification.ordinary = false;
        } else {
            classification.ordinary &= exact_ordinary;
        }
        return;
    }
    classification.ordinary &= exact_ordinary;
}

fn has_display_marker(value: &SafeDisplayValue) -> bool {
    value
        .spans()
        .any(|(_, role)| role == DisplayRole::Marker)
}

impl CapturedValue {
    /// Renders the released `effective`/`pending` projection outside all loader locks
    /// (`CFG-API-11`, `CQC-ACC-16`).
    pub(super) async fn render(
        &self,
        scope: &Scope,
        graph: BindingGraph,
        registry: Option<&BindingRegistry>,
    ) -> RenderedValue {
        let Ok(path) = self.metadata.key().path().to_core_path() else {
            return RenderedValue::unavailable(SensitivityClass::Unknown);
        };
        let target_class = classify_target(
            &graph,
            &mut SensitivityLookup::new(registry),
            &path,
        );
        let Some(proof) = self.proof.as_ref() else {
            return RenderedValue::unavailable(target_class);
        };
        let input = crate::editor_read::presentation_input(
            &self.snapshot,
            &self.pending_paths,
            &self.metadata,
            Some(proof),
            false,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: self.metadata.clone(),
        };
        let batch = match PresentationBatch::new(vec![(request, input)], graph.clone()) {
            Ok(batch) => batch,
            Err(_) => return RenderedValue::unavailable(target_class),
        };
        let rows = match batch.dispatch(scope).await {
            Ok(rows) => rows,
            Err(_) => return RenderedValue::unavailable(target_class),
        };
        let Some(row) = rows
            .into_iter()
            .find(|row| row.key == *self.metadata.key())
        else {
            return RenderedValue::unavailable(target_class);
        };
        let effective_origin = row.effective_origin;
        let pending = match row.pending {
            Disclosure::Known(Some(_)) => Some(true),
            Disclosure::Known(None) => Some(false),
            Disclosure::Withheld => None,
        };
        let chosen = match (&row.effective, &row.pending) {
            (Disclosure::Known(_), Disclosure::Known(Some(pending_value))) => {
                Some(pending_value.clone())
            }
            (Disclosure::Known(effective_value), Disclosure::Known(None)) => {
                Some(effective_value.clone())
            }
            _ => None,
        };
        let ReleasedValueParts {
            value,
            sensitivity,
        } = classify_released_value(registry, &path, target_class, chosen);
        RenderedValue {
            value,
            pending,
            effective_origin,
            sensitivity,
        }
    }
}

/// Renders the through-project-`Temp` cutoff projection from one detached cutoff snapshot and
/// exact `Arc`-bound cutoff `field_sources` (`CFG-API-11`, `CQC-ACC-16`). Pending is never
/// consulted (`pending` evidence is `None`) and only `row.effective` supplies value content.
pub(super) struct ProjectCutoffView {
    pub(super) metadata: PresentationMetadata,
    pub(super) snapshot: Arc<rcode_core::ConfigSnapshot>,
    pub(super) field_sources: Option<Vec<FieldSourceEvidence>>,
}

impl ProjectCutoffView {
    pub(super) async fn render(
        &self,
        scope: &Scope,
        graph: BindingGraph,
        registry: Option<&BindingRegistry>,
    ) -> RenderedValue {
        let Ok(path) = self.metadata.key().path().to_core_path() else {
            return RenderedValue::unavailable(SensitivityClass::Unknown);
        };
        let target_class = classify_target(
            &graph,
            &mut SensitivityLookup::new(registry),
            &path,
        );
        let Some(fields) = self.field_sources.clone() else {
            return RenderedValue::unavailable(target_class);
        };
        let evidence = PresentationEvidence::from_member_selection(
            Arc::clone(&self.snapshot),
            &self.metadata,
            PresentationView::Effective,
            fields,
            None,
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&self.snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: self.metadata.clone(),
        };
        let batch = match PresentationBatch::new(vec![(request, input)], graph.clone()) {
            Ok(batch) => batch,
            Err(_) => return RenderedValue::unavailable(target_class),
        };
        let rows = match batch.dispatch(scope).await {
            Ok(rows) => rows,
            Err(_) => return RenderedValue::unavailable(target_class),
        };
        let Some(row) = rows
            .into_iter()
            .find(|row| row.key == *self.metadata.key())
        else {
            return RenderedValue::unavailable(target_class);
        };
        let effective_origin = row.effective_origin;
        let chosen = match &row.effective {
            Disclosure::Known(value) => Some(value.clone()),
            Disclosure::Withheld => None,
        };
        let ReleasedValueParts {
            value,
            sensitivity,
        } = classify_released_value(registry, &path, target_class, chosen);
        RenderedValue {
            value,
            pending: None,
            effective_origin,
            sensitivity,
        }
    }
}

fn classify_released_value(
    registry: Option<&BindingRegistry>,
    path: &ConfigPath,
    target_class: SensitivityClass,
    chosen: Option<SafeDisplayValue>,
) -> ReleasedValueParts {
    let released = chosen.filter(|value| !has_display_marker(value));
    let (value, sensitivity) = match released {
        Some(value) => {
            if target_class == SensitivityClass::WriteOnly {
                (None, SensitivityClass::WriteOnly)
            } else {
                let shape = classify_selected_shape(registry, path, &value);
                if shape.sensitive {
                    (None, SensitivityClass::WriteOnly)
                } else if target_class == SensitivityClass::Ordinary
                    && shape.ordinary
                    && valid_toml_literal(value.as_str())
                {
                    (Some(value), SensitivityClass::Ordinary)
                } else {
                    (None, SensitivityClass::Unknown)
                }
            }
        }
        None => (
            None,
            if target_class == SensitivityClass::WriteOnly {
                SensitivityClass::WriteOnly
            } else {
                SensitivityClass::Unknown
            },
        ),
    };
    ReleasedValueParts { value, sensitivity }
}

struct ReleasedValueParts {
    value: Option<SafeDisplayValue>,
    sensitivity: SensitivityClass,
}

impl RenderedValue {
    fn unavailable(target_class: SensitivityClass) -> Self {
        Self {
            value: None,
            pending: None,
            effective_origin: Disclosure::Withheld,
            sensitivity: if target_class == SensitivityClass::WriteOnly {
                SensitivityClass::WriteOnly
            } else {
                SensitivityClass::Unknown
            },
        }
    }
}

impl LoaderCore {
    /// Captures one accepted snapshot/proof/pending identity and stable readable token under the
    /// caller's held loader transaction guard (`CFG-API-11`).
    ///
    /// Returns `Ok(None)` only when `path` has no exact verified public presentation metadata.
    /// An unavailable proof is retained as `None` so value-bearing callers fail closed while
    /// commit feedback can still report withheld status.
    pub(super) fn capture_value(
        &self,
        scope: &Scope,
        graph: &BindingGraph,
        path: &ConfigPath,
    ) -> Result<Option<CapturedValue>, CatalogError> {
        if !crate::transaction::valid_overlay_path(path.segments()) {
            return Err(CatalogError::Unavailable);
        }
        let Some(metadata) = metadata_at(graph, path) else {
            return Ok(None);
        };
        let canonical = render_canonical_segments(path.segments());
        let capture = self
            .capture_virtual_read(
                scope,
                VirtualFileRouteKind::Values,
                &canonical,
                VirtualFileTokenKind::Readable,
            )
            .map_err(|_| CatalogError::Unavailable)?;
        Ok(Some(CapturedValue {
            metadata,
            snapshot: capture.selected,
            pending_paths: capture.pending_paths,
            proof: capture.accepted,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provenance::{CandidateProvenance, SnapshotProof, SourceLayer};
    use rcode_config_contract::{
        ApplyTiming, ConfigPresentationPayload, DisclosurePolicy, FactDeclaration, FactKey,
        FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, MemberSelection,
        OwnerDeclaration, OwnerRegistration, PartialSection, PresentationKey, PresentationRow,
        SectionAbsent, SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
    };
    use rcode_core::{
        ConfigDocument, ConfigResolutionContext, CoreError, CoreResult, HookOutcome, Scope,
    };

    #[test]
    fn recursive_syntax_json_preserves_static_shape_and_order() {
        use rcode_config_contract::{ArraySyntax, FloatSyntax, MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax};
        let syntax = InputSyntax::Map(&MapSyntax {
            key: MapKeySyntax { non_empty: true, rule: None },
            value: InputSyntax::Object(&ObjectSyntax {
                fields: &[ObjectFieldSyntax {
                    name: "values",
                    required: true,
                    syntax: InputSyntax::Array(&ArraySyntax {
                        items: InputSyntax::Float(&FloatSyntax {
                            min: Some("0.5"), max: None, finite: true, rule: None,
                        }),
                        min_items: Some(1), max_items: None, unique: false, rule: None,
                    }),
                }],
                unknown_fields: UnknownFields::Reject,
                rule: None,
            }),
            key_completion: MapKeyCompletion::ConfiguredIds,
            rule: None,
        });
        assert_eq!(syntax_json(syntax), r#"{"kind":"map","key":{"non_empty":true,"rule":null},"value":{"kind":"object","fields":[{"name":"values","required":true,"syntax":{"kind":"array","items":{"kind":"float","min":0.5,"max":null,"finite":true,"rule":null},"min_items":1,"max_items":null,"unique":false,"rule":null}}],"unknown_fields":"reject","rule":null},"key_completion":"configured_ids","rule":null}"#);
    }

    const PLAIN_FIELD: FieldKey = FieldKey::new("plain");
    const SECRET_FIELD: FieldKey = FieldKey::new("secret");
    const CREDENTIAL_FIELD: FieldKey = FieldKey::new("credential");
    const GROUP_FIELD: FieldKey = FieldKey::new("group");
    const CHILD_FIELD: FieldKey = FieldKey::new("child");
    const AGGREGATE_FIELD: FieldKey = FieldKey::new("aggregate");
    const AGGREGATE_SECRET_FIELD: FieldKey = FieldKey::new("aggregate_secret");
    const ARRAY_FIELD: FieldKey = FieldKey::new("array");
    const NESTED_ARRAY_FIELD: FieldKey = FieldKey::new("nested_array");
    const PROTECTED_GROUP_FIELD: FieldKey = FieldKey::new("protected_group");
    const PROTECTED_CHILD_FIELD: FieldKey = FieldKey::new("protected_child");
    const OVERFLOW_FIELD: FieldKey = FieldKey::new("overflow");
    const DUPLICATE_TABLE_FIELD: FieldKey = FieldKey::new("duplicate_table");
    const DUPLICATE_CHILD_FIELD: FieldKey = FieldKey::new("duplicate_child");

    const PLAIN_FACT: FactKey<String> = FactKey::new("catalog_fixture.plain.final");
    const SECRET_FACT: FactKey<String> = FactKey::new("catalog_fixture.secret.final");
    const CREDENTIAL_FACT: FactKey<String> = FactKey::new("catalog_fixture.credential.final");
    const GROUP_FACT: FactKey<String> = FactKey::new("catalog_fixture.group.final");
    const CHILD_FACT: FactKey<String> = FactKey::new("catalog_fixture.group.child.final");
    const AGGREGATE_FACT: FactKey<String> = FactKey::new("catalog_fixture.aggregate.final");
    const AGGREGATE_SECRET_FACT: FactKey<String> =
        FactKey::new("catalog_fixture.aggregate.secret.final");
    const ARRAY_FACT: FactKey<String> = FactKey::new("catalog_fixture.array.final");
    const NESTED_ARRAY_FACT: FactKey<String> = FactKey::new("catalog_fixture.nested_array.final");
    const PROTECTED_GROUP_FACT: FactKey<String> =
        FactKey::new("catalog_fixture.protected_group.final");
    const PROTECTED_CHILD_FACT: FactKey<String> =
        FactKey::new("catalog_fixture.protected_group.hidden_secret.final");
    const OVERFLOW_FACT: FactKey<String> = FactKey::new("catalog_fixture.overflow.final");
    const DUPLICATE_TABLE_FACT: FactKey<String> =
        FactKey::new("catalog_fixture.duplicate_table.final");
    const DUPLICATE_CHILD_FACT: FactKey<String> =
        FactKey::new("catalog_fixture.duplicate_table.child.final");

    const PLAIN_KEY: PresentationKey =
        PresentationKey::new("catalog_fixture.plain", FieldPath::new(&["catalog_fixture", "plain"]));
    const SECRET_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.secret",
        FieldPath::new(&["catalog_fixture", "secret"]),
    );
    const CREDENTIAL_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.credential",
        FieldPath::new(&["catalog_fixture", "credential"]),
    );
    const GROUP_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.group",
        FieldPath::new(&["catalog_fixture", "group"]),
    );
    const CHILD_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.group.child",
        FieldPath::new(&["catalog_fixture", "group", "child"]),
    );
    const AGGREGATE_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.aggregate",
        FieldPath::new(&["catalog_fixture", "aggregate"]),
    );
    const AGGREGATE_SECRET_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.aggregate_secret",
        FieldPath::new(&["catalog_fixture", "aggregate", "secret"]),
    );
    const ARRAY_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.array",
        FieldPath::new(&["catalog_fixture", "array"]),
    );
    const NESTED_ARRAY_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.nested_array",
        FieldPath::new(&["catalog_fixture", "nested_array"]),
    );
    const PROTECTED_GROUP_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.protected_group",
        FieldPath::new(&["catalog_fixture", "protected_group"]),
    );
    const OVERFLOW_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.overflow",
        FieldPath::new(&["catalog_fixture", "overflow"]),
    );
    const DUPLICATE_TABLE_KEY: PresentationKey = PresentationKey::new(
        "catalog_fixture.duplicate_table",
        FieldPath::new(&["catalog_fixture", "duplicate_table"]),
    );
    const PROTECTED_GROUP_SELECTION: MemberSelection =
        MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);

    fn constant(_: &rcode_config_contract::Candidate<'_>, _: &rcode_config_contract::DeclaredInputs<'_>) -> CoreResult<String> {
        Ok(String::new())
    }

    fn field(
        key: FieldKey,
        path: FieldPath,
        fact: &FactKey<String>,
        sensitivity: PersistenceSensitivity,
    ) -> FieldDeclaration {
        FieldDeclaration::new(
            key,
            path,
            fact.id(),
            None,
            FieldAbsent::Optional,
            FieldNull::TreatAsAbsent,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            sensitivity,
        )
    }

    struct Fixture {
        registry: BindingRegistry,
        owner: OwnerRegistration,
        graph: BindingGraph,
    }

    fn fixture() -> Fixture {
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "catalog_fixture",
            "catalog_fixture",
            "catalog_fixture.validate",
            SectionAbsent::Defaults,
            SectionNull::TreatAsAbsent,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                field(
                    PLAIN_FIELD,
                    FieldPath::new(&["catalog_fixture", "plain"]),
                    &PLAIN_FACT,
                    PersistenceSensitivity::Ordinary,
                )
                .with_scope(FieldScope::Workspace),
                field(
                    SECRET_FIELD,
                    FieldPath::new(&["catalog_fixture", "secret"]),
                    &SECRET_FACT,
                    PersistenceSensitivity::Sensitive,
                ),
                field(
                    CREDENTIAL_FIELD,
                    FieldPath::new(&["catalog_fixture", "credential"]),
                    &CREDENTIAL_FACT,
                    PersistenceSensitivity::Credential,
                ),
                field(
                    GROUP_FIELD,
                    FieldPath::new(&["catalog_fixture", "group"]),
                    &GROUP_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    CHILD_FIELD,
                    FieldPath::new(&["catalog_fixture", "group", "child"]),
                    &CHILD_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    AGGREGATE_FIELD,
                    FieldPath::new(&["catalog_fixture", "aggregate"]),
                    &AGGREGATE_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    AGGREGATE_SECRET_FIELD,
                    FieldPath::new(&["catalog_fixture", "aggregate", "secret"]),
                    &AGGREGATE_SECRET_FACT,
                    PersistenceSensitivity::Sensitive,
                ),
                field(
                    ARRAY_FIELD,
                    FieldPath::new(&["catalog_fixture", "array"]),
                    &ARRAY_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    NESTED_ARRAY_FIELD,
                    FieldPath::new(&["catalog_fixture", "nested_array"]),
                    &NESTED_ARRAY_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    PROTECTED_GROUP_FIELD,
                    FieldPath::new(&["catalog_fixture", "protected_group"]),
                    &PROTECTED_GROUP_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    PROTECTED_CHILD_FIELD,
                    FieldPath::new(&["catalog_fixture", "protected_group", "hidden_secret"]),
                    &PROTECTED_CHILD_FACT,
                    PersistenceSensitivity::Sensitive,
                )
                .with_protected_name(),
                field(
                    OVERFLOW_FIELD,
                    FieldPath::new(&["catalog_fixture", "overflow"]),
                    &OVERFLOW_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    DUPLICATE_TABLE_FIELD,
                    FieldPath::new(&["catalog_fixture", "duplicate_table"]),
                    &DUPLICATE_TABLE_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    DUPLICATE_CHILD_FIELD,
                    FieldPath::new(&["catalog_fixture", "duplicate_table", "child"]),
                    &DUPLICATE_CHILD_FACT,
                    PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        for (fact, field) in [
            (PLAIN_FACT, PLAIN_FIELD),
            (SECRET_FACT, SECRET_FIELD),
            (CREDENTIAL_FACT, CREDENTIAL_FIELD),
            (GROUP_FACT, GROUP_FIELD),
            (CHILD_FACT, CHILD_FIELD),
            (AGGREGATE_FACT, AGGREGATE_FIELD),
            (AGGREGATE_SECRET_FACT, AGGREGATE_SECRET_FIELD),
            (ARRAY_FACT, ARRAY_FIELD),
            (NESTED_ARRAY_FACT, NESTED_ARRAY_FIELD),
            (PROTECTED_GROUP_FACT, PROTECTED_GROUP_FIELD),
            (PROTECTED_CHILD_FACT, PROTECTED_CHILD_FIELD),
            (OVERFLOW_FACT, OVERFLOW_FIELD),
            (DUPLICATE_TABLE_FACT, DUPLICATE_TABLE_FIELD),
            (DUPLICATE_CHILD_FACT, DUPLICATE_CHILD_FIELD),
        ] {
            owner
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [field],
                    [],
                    constant,
                ))
                .expect("register fixture fact");
        }
        for (key, description, field, fact, syntax) in [
            (
                PLAIN_KEY,
                "plain fixture setting",
                PLAIN_FIELD,
                PLAIN_FACT,
                Some(InputSyntax::String),
            ),
            (
                SECRET_KEY,
                "secret fixture setting",
                SECRET_FIELD,
                SECRET_FACT,
                None,
            ),
            (
                CREDENTIAL_KEY,
                "credential fixture setting",
                CREDENTIAL_FIELD,
                CREDENTIAL_FACT,
                None,
            ),
            (
                GROUP_KEY,
                "group fixture setting",
                GROUP_FIELD,
                GROUP_FACT,
                None,
            ),
            (
                CHILD_KEY,
                "group child fixture setting",
                CHILD_FIELD,
                CHILD_FACT,
                None,
            ),
            (
                AGGREGATE_KEY,
                "aggregate fixture setting",
                AGGREGATE_FIELD,
                AGGREGATE_FACT,
                None,
            ),
            (
                AGGREGATE_SECRET_KEY,
                "aggregate secret fixture setting",
                AGGREGATE_SECRET_FIELD,
                AGGREGATE_SECRET_FACT,
                None,
            ),
            (
                ARRAY_KEY,
                "array fixture setting",
                ARRAY_FIELD,
                ARRAY_FACT,
                Some(InputSyntax::BoolArray),
            ),
            (
                NESTED_ARRAY_KEY,
                "nested array fixture setting",
                NESTED_ARRAY_FIELD,
                NESTED_ARRAY_FACT,
                Some(InputSyntax::EnumArray(&["a", "b"])),
            ),
            (
                PROTECTED_GROUP_KEY,
                "protected group fixture setting",
                PROTECTED_GROUP_FIELD,
                PROTECTED_GROUP_FACT,
                None,
            ),
            (
                OVERFLOW_KEY,
                "overflow fixture setting",
                OVERFLOW_FIELD,
                OVERFLOW_FACT,
                None,
            ),
            (
                DUPLICATE_TABLE_KEY,
                "duplicate table fixture setting",
                DUPLICATE_TABLE_FIELD,
                DUPLICATE_TABLE_FACT,
                None,
            ),
        ] {
            let mut declaration = if key == PROTECTED_GROUP_KEY {
                // Graph permits an ancestor presentation over a protected child only through
                // an explicit member selection that omits the protected member.
                rcode_config_contract::PresentationDeclaration::new(
                    key,
                    description,
                    [],
                    [field],
                )
                .with_member_selection(PROTECTED_GROUP_SELECTION)
            } else {
                rcode_config_contract::PresentationDeclaration::new(
                    key,
                    description,
                    [fact.id()],
                    [field],
                )
            };
            if let Some(syntax) = syntax {
                declaration = declaration.with_syntax(syntax);
            }
            owner
                .register_presentation(declaration)
                .expect("register fixture presentation");
        }
        let graph = registry.verify().expect("fixture graph verifies");
        Fixture {
            registry,
            owner,
            graph,
        }
    }

    fn fixture_present(
        owner: &OwnerRegistration,
        batch: &mut PresentationBatch,
    ) -> CoreResult<()> {
        batch.for_owner(owner, |payload: &mut ConfigPresentationPayload| -> CoreResult<()> {
            let key = *payload.request().metadata.key();
            let value = match key.name() {
                "catalog_fixture.plain" => SafeDisplayValue::string("plain-value"),
                "catalog_fixture.secret" => SafeDisplayValue::string("secret-value"),
                "catalog_fixture.credential" => SafeDisplayValue::string("credential-value"),
                "catalog_fixture.group" => SafeDisplayValue::inline_table(vec![(
                    "child".to_string(),
                    SafeDisplayValue::string("leaf"),
                )]),
                "catalog_fixture.group.child" => SafeDisplayValue::string("leaf"),
                "catalog_fixture.aggregate" => SafeDisplayValue::inline_table(vec![(
                    "secret".to_string(),
                    SafeDisplayValue::string("hidden"),
                )]),
                "catalog_fixture.aggregate_secret" => SafeDisplayValue::string("hidden"),
                "catalog_fixture.array" => {
                    SafeDisplayValue::array(vec![SafeDisplayValue::boolean(true)])
                }
                "catalog_fixture.nested_array" => SafeDisplayValue::array(vec![
                    SafeDisplayValue::inline_table(vec![(
                        "a".to_string(),
                        SafeDisplayValue::string("b"),
                    )]),
                ]),
                "catalog_fixture.overflow" => SafeDisplayValue::integer(i128::MAX),
                "catalog_fixture.duplicate_table" => SafeDisplayValue::inline_table(vec![
                    ("child".to_string(), SafeDisplayValue::string("leaf")),
                    ("child".to_string(), SafeDisplayValue::string("other")),
                ]),
                _ => return Ok(()),
            };
            let mut source = rcode_config_contract::SourceFlags::default();
            for field in payload.request().metadata.field_closure() {
                let Disclosure::Known(flags) = payload.evidence().source(field) else {
                    return Ok(());
                };
                source = source.union(flags);
            }
            let row = PresentationRow::new(
                key,
                Disclosure::Withheld,
                Disclosure::Known(value),
                Disclosure::Known(ApplyTiming::Immediate),
                Disclosure::Known(source),
            );
            payload.push(owner, row)
        })?;
        Ok(())
    }

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).expect("valid test path")
    }

    #[test]
    fn canonical_key_rendering_and_strict_decoding() {
        let rendered = render_canonical_segments(&[
            "providers".to_string(),
            "a.b".to_string(),
            "with space".to_string(),
            "slash/key".to_string(),
        ]);
        assert_eq!(rendered, r#"providers."a.b"."with space"."slash/key""#);
        let parsed = parse_canonical_key(&rendered).expect("canonical key parses");
        assert_eq!(
            parsed.segments(),
            &[
                "providers".to_string(),
                "a.b".to_string(),
                "with space".to_string(),
                "slash/key".to_string(),
            ]
        );
        assert_eq!(
            parse_canonical_prefix("demo.key-1_OK")
                .expect("bare canonical prefix"),
            vec!["demo".to_string(), "key-1_OK".to_string()]
        );
        for raw in [
            r#"providers."a""#,
            " providers.a",
            "providers.a ",
            "providers..a",
            "providers.a.",
            "providers.a=1",
            "[providers]",
            "providers.'a.b'",
            "providers.%20",
            "\"a\\u0001b\"",
            "\"   \"",
            "\"\\t\"",
        ] {
            assert!(
                parse_canonical_key(raw).is_none(),
                "noncanonical key rejected: {raw:?}"
            );
            assert!(parse_canonical_prefix(raw).is_none());
        }
        assert_eq!(
            parse_canonical_key("\"with space\"")
                .expect("nonblank spaced key")
                .segments(),
            &["with space".to_string()]
        );
        assert_eq!(
            parse_canonical_key("\" a \"")
                .expect("nonblank padded key")
                .segments(),
            &[" a ".to_string()]
        );
        assert_eq!(
            parse_canonical_key("\"a\\\"b\"")
                .expect("escaped quote key")
                .segments(),
            &["a\"b".to_string()]
        );
        assert!(parse_canonical_key("").is_none());
    }

    #[test]
    fn metadata_json_exposes_only_static_public_fields() {
        let fixture = fixture();
        let groups: serde_json::Value =
            serde_json::from_str(&groups_json(&fixture.graph, &[])).expect("groups JSON");
        let entries = groups.as_array().expect("groups array");
        assert_eq!(entries.len(), 12);
        let mut previous = String::new();
        for entry in entries {
            let path = entry["path"].as_str().expect("path string");
            assert!(path >= previous.as_str(), "groups sorted by canonical path");
            previous = path.to_string();
            let object = entry.as_object().expect("entry object");
            assert_eq!(object.len(), 3);
            assert!(object.contains_key("description"));
            assert!(!entry.to_string().contains("value"));
        }
        let filtered: serde_json::Value =
            serde_json::from_str(&groups_json(&fixture.graph, &["catalog_fixture".to_string(), "group".to_string()]))
                .expect("filtered groups JSON");
        let filtered = filtered.as_array().expect("filtered array");
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0]["path"], "catalog_fixture.group");
        assert_eq!(filtered[1]["path"], "catalog_fixture.group.child");

        let plain_raw = definition_json(&fixture.graph, &path(&["catalog_fixture", "plain"]))
            .expect("plain definition");
        assert!(plain_raw.starts_with(
            "{\"key\":\"catalog_fixture.plain\",\"path\":\"catalog_fixture.plain\",\"description\":\"plain fixture setting\",\"scope\":\"workspace\",\"syntax\":"
        ));
        let plain: serde_json::Value = serde_json::from_str(&plain_raw).expect("definition JSON");
        assert_eq!(
            plain,
            serde_json::json!({
                "key": "catalog_fixture.plain",
                "path": "catalog_fixture.plain",
                "description": "plain fixture setting",
                "scope": "workspace",
                "syntax": {"kind": "string"},
            })
        );
        let secret_value: serde_json::Value = serde_json::from_str(
            &definition_json(&fixture.graph, &path(&["catalog_fixture", "secret"]))
                .expect("secret definition"),
        )
        .expect("secret JSON");
        assert_eq!(secret_value["scope"], serde_json::json!("global"));
        let array = definition_json(&fixture.graph, &path(&["catalog_fixture", "array"]))
            .expect("array definition");
        let array: serde_json::Value = serde_json::from_str(&array).expect("array JSON");
        assert_eq!(array["syntax"], serde_json::json!({"kind": "bool_array"}));
        let nested = definition_json(&fixture.graph, &path(&["catalog_fixture", "nested_array"]))
            .expect("nested array definition");
        let nested: serde_json::Value = serde_json::from_str(&nested).expect("nested JSON");
        assert_eq!(
            nested["syntax"],
            serde_json::json!({"kind": "enum_array", "values": ["a", "b"]})
        );
        let secret = definition_json(&fixture.graph, &path(&["catalog_fixture", "secret"]))
            .expect("secret definition");
        let secret: serde_json::Value = serde_json::from_str(&secret).expect("secret JSON");
        assert_eq!(secret["syntax"], serde_json::Value::Null);
        assert!(!secret.to_string().contains("hidden"));
        assert!(definition_json(&fixture.graph, &path(&["catalog_fixture", "missing"])).is_none());
        assert!(definition_json(&fixture.graph, &path(&["catalog_fixture"])).is_none());
    }

    #[test]
    fn composed_guides_append_sorted_escaped_public_declarations() {
        let spec = GuideSpec {
            static_guide: Some("# Static guide"),
            sources: &[
                GuideSource::StatusVariables,
                GuideSource::ToolNames,
                GuideSource::VirtualPrefixes,
            ],
        };
        let public = PublicGuideSources {
            status_variables: vec![
                StatusVariableDeclaration {
                    key: "zz_key",
                    description: "desc *with* <markup> \u{1b}",
                    kind: StatusValueKind::Text,
                    demand: StatusValueDemand {
                        paths: true,
                        config_version: true,
                        ..Default::default()
                    },
                },
                StatusVariableDeclaration {
                    key: "aa_key",
                    description: "simple",
                    kind: StatusValueKind::Count,
                    demand: StatusValueDemand::default(),
                },
            ],
            tool_names: vec!["zeta".to_string(), "alpha".to_string(), "alpha".to_string()],
            virtual_prefixes: vec!["zz".to_string(), "aa".to_string()],
        };
        let body = compose_guide(&spec, &public);
        assert!(body.starts_with("# Static guide\n\n## Registered status variables"));
        let aa = body.find("aa_key").expect("aa status key");
        let zz = body.find("zz_key").expect("zz status key");
        assert!(aa < zz, "status declarations sorted by key");
        assert!(body.contains("`config_version`, `paths`"));
        assert!(body.contains("desc \\*with\\* \\<markup\\> \\u{1b}"));
        assert!(!body.contains('\u{1b}'), "control characters are escaped");
        let alpha = body.find("- `alpha`").expect("alpha tool");
        let zeta = body.find("- `zeta`").expect("zeta tool");
        assert!(alpha < zeta, "tool names sorted");
        assert_eq!(body.matches("- `alpha`").count(), 1, "tool names deduped");
        let prefix_aa = body.find("- `aa`").expect("aa prefix");
        let prefix_zz = body.find("- `zz`").expect("zz prefix");
        assert!(prefix_aa < prefix_zz, "virtual prefixes sorted");

        let source_only = GuideSpec {
            static_guide: None,
            sources: &[GuideSource::ToolNames],
        };
        let body = compose_guide(&source_only, &PublicGuideSources::default());
        assert!(body.starts_with("## Registered tool names"));
        assert!(body.contains("No public tool names are registered."));
    }

    #[test]
    fn sensitivity_blocks_exact_credential_and_enclosing_aggregates() {
        let fixture = fixture();
        let registry = Some(&fixture.registry);
        let classify = |segments: &[&str]| {
            target_sensitivity(&fixture.graph, registry, &path(segments))
        };
        assert_eq!(classify(&["catalog_fixture", "plain"]), SensitivityClass::Ordinary);
        assert_eq!(classify(&["catalog_fixture", "group"]), SensitivityClass::Ordinary);
        assert_eq!(classify(&["catalog_fixture", "group", "child"]), SensitivityClass::Ordinary);
        assert_eq!(classify(&["catalog_fixture", "secret"]), SensitivityClass::WriteOnly);
        assert_eq!(
            classify(&["catalog_fixture", "credential"]),
            SensitivityClass::WriteOnly
        );
        // Ancestor of a public Sensitive descendant is an enclosing aggregate.
        assert_eq!(
            classify(&["catalog_fixture", "aggregate"]),
            SensitivityClass::WriteOnly
        );
        // Public metadata descendant under a non-declared prefix still blocks.
        assert_eq!(classify(&["catalog_fixture"]), SensitivityClass::WriteOnly);
        // A verified protected Sensitive child blocks its ordinary aggregate even though it is
        // absent from public metadata and its name is never disclosed.
        assert_eq!(
            classify(&["catalog_fixture", "protected_group"]),
            SensitivityClass::WriteOnly
        );
        assert_eq!(
            classify(&["catalog_fixture", "protected_group", "hidden_secret"]),
            SensitivityClass::WriteOnly
        );
        let groups = groups_json(&fixture.graph, &[]);
        assert!(groups.contains("catalog_fixture.protected_group"));
        assert!(!groups.contains("hidden_secret"));
        assert!(!groups.contains("protected child"));
        assert_eq!(classify(&["unknown"]), SensitivityClass::Unknown);
        assert!(target_is_write_only(
            &fixture.graph,
            registry,
            &path(&["catalog_fixture", "aggregate"])
        ));
        assert!(!target_is_write_only(
            &fixture.graph,
            registry,
            &path(&["catalog_fixture", "plain"])
        ));
    }

    #[test]
    fn valid_toml_literal_rejects_out_of_range_and_duplicate_keys() {
        assert!(!valid_toml_literal("18446744073709551615"));
        assert!(!valid_toml_literal(&SafeDisplayValue::integer(i128::MAX).as_str()));
        assert!(!valid_toml_literal(r#"{ child = "leaf", child = "other" }"#));
        assert!(!valid_toml_literal("42\nextra = 7"));
        assert!(!valid_toml_literal(""));
        assert!(valid_toml_literal(r#"{ child = "leaf" }"#));
        assert!(valid_toml_literal(r#""with space""#));
        // Validation is syntactic/semantic TOML only: no executable-string rejection.
        assert!(valid_toml_literal(r#""!command""#));
    }

    #[test]
    fn selected_shape_requires_exact_ordinary_leaves() {
        let fixture = fixture();
        let registry = Some(&fixture.registry);
        let plain_path = path(&["catalog_fixture", "plain"]);
        let scalar = classify_selected_shape(
            registry,
            &plain_path,
            &SafeDisplayValue::string("plain"),
        );
        assert!(scalar.ordinary && !scalar.sensitive);

        let group_path = path(&["catalog_fixture", "group"]);
        let inline = classify_selected_shape(
            registry,
            &group_path,
            &SafeDisplayValue::inline_table(vec![(
                "child".to_string(),
                SafeDisplayValue::string("leaf"),
            )]),
        );
        assert!(inline.ordinary && !inline.sensitive);

        let aggregate_path = path(&["catalog_fixture", "aggregate"]);
        let sensitive_leaf = classify_selected_shape(
            registry,
            &aggregate_path,
            &SafeDisplayValue::inline_table(vec![(
                "secret".to_string(),
                SafeDisplayValue::string("hidden"),
            )]),
        );
        assert!(sensitive_leaf.sensitive);

        let unowned_leaf = classify_selected_shape(
            registry,
            &group_path,
            &SafeDisplayValue::inline_table(vec![(
                "unknown".to_string(),
                SafeDisplayValue::string("x"),
            )]),
        );
        assert!(!unowned_leaf.ordinary && !unowned_leaf.sensitive);

        let array_path = path(&["catalog_fixture", "array"]);
        let scalar_array = classify_selected_shape(
            registry,
            &array_path,
            &SafeDisplayValue::array(vec![SafeDisplayValue::boolean(true)]),
        );
        assert!(scalar_array.ordinary);

        let nested_array_path = path(&["catalog_fixture", "nested_array"]);
        let nested_array = classify_selected_shape(
            registry,
            &nested_array_path,
            &SafeDisplayValue::array(vec![SafeDisplayValue::inline_table(vec![(
                "a".to_string(),
                SafeDisplayValue::string("b"),
            )])]),
        );
        assert!(!nested_array.ordinary && !nested_array.sensitive);
    }

    #[tokio::test]
    async fn render_fails_closed_without_accepted_proof_and_keeps_write_only_class() {
        let fixture = fixture();
        let scope = Scope::new_root(ConfigDocument::new());
        let snapshot = scope.config_store().current();
        let metadata = metadata_at(&fixture.graph, &path(&["catalog_fixture", "secret"]))
            .expect("secret metadata");
        let captured = CapturedValue {
            metadata,
            snapshot,
            pending_paths: Vec::new(),
            proof: None,
        };
        let rendered = captured
            .render(&scope, fixture.graph.clone(), Some(&fixture.registry))
            .await;
        assert!(rendered.value.is_none());
        assert!(rendered.pending.is_none());
        assert_eq!(rendered.sensitivity, SensitivityClass::WriteOnly);

        let metadata = metadata_at(&fixture.graph, &path(&["catalog_fixture", "plain"]))
            .expect("plain metadata");
        let captured = CapturedValue {
            metadata,
            snapshot: scope.config_store().current(),
            pending_paths: Vec::new(),
            proof: None,
        };
        let rendered = captured
            .render(&scope, fixture.graph.clone(), Some(&fixture.registry))
            .await;
        assert!(rendered.value.is_none());
        assert!(rendered.pending.is_none());
        assert_eq!(rendered.sensitivity, SensitivityClass::Unknown);
    }

    #[tokio::test]
    async fn render_releases_only_proven_ordinary_values_and_discloses_pending_safely() {
        let fixture = fixture();
        let core = LoaderCore::new();
        let initial = serde_json::json!({
            "catalog_fixture": {
                "plain": "raw",
                "secret": "raw",
                "credential": "raw",
                "group": {"child": "raw"},
                "aggregate": {"secret": "raw"},
                "array": [],
                "nested_array": [],
                "overflow": "raw",
                "duplicate_table": {"child": "raw"}
            }
        })
        .as_object()
        .expect("initial object")
        .clone();
        let scope = Scope::new_root(initial.clone());
        scope
            .register_service::<BindingRegistry>(Arc::new(fixture.registry.clone()))
            .expect("register binding registry");
        let presentation_owner = fixture.owner.clone();
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, payload| {
                let owner = presentation_owner.clone();
                Box::pin(async move {
                    fixture_present(&owner, payload)?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            })
            .expect("register presentation hook");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze config store");
        let selected = scope.config_store().current();
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&initial, SourceLayer::File);
        provenance.matches_document(&initial);
        {
            let mut state = crate::lock(&core.state);
            state.scope = Some(scope.clone());
            state.proof = Some(SnapshotProof::new(Arc::clone(&selected), provenance));
        }
        let graph = verify_bindings(Some(&fixture.registry)).expect("verify fixture graph");
        let registry = Some(&fixture.registry);

        let render = |segments: &[&str]| {
            let core = &core;
            let scope = &scope;
            let graph = graph.clone();
            let path = path(segments);
            async move {
                let captured = core
                    .capture_value(scope, &graph, &path)
                    .expect("capture accepted value")
                    .expect("registered metadata");
                assert!(captured.proof.is_some());
                captured.render(scope, graph, registry).await
            }
        };

        let ordinary = render(&["catalog_fixture", "plain"]).await;
        assert_eq!(ordinary.sensitivity, SensitivityClass::Ordinary);
        assert_eq!(ordinary.pending, Some(false));
        assert_eq!(
            ordinary
                .value
                .expect("ordinary value released")
                .as_str(),
            "\"plain-value\""
        );

        // A Sensitive path stays write-only even when the owner presentation releases its value.
        let secret = render(&["catalog_fixture", "secret"]).await;
        assert_eq!(secret.sensitivity, SensitivityClass::WriteOnly);
        assert!(secret.value.is_none());
        assert_eq!(secret.pending, Some(false));

        let credential = render(&["catalog_fixture", "credential"]).await;
        assert_eq!(credential.sensitivity, SensitivityClass::WriteOnly);
        assert!(credential.value.is_none());

        let aggregate = render(&["catalog_fixture", "aggregate"]).await;
        assert_eq!(aggregate.sensitivity, SensitivityClass::WriteOnly);
        assert!(aggregate.value.is_none());

        let group = render(&["catalog_fixture", "group"]).await;
        assert_eq!(group.sensitivity, SensitivityClass::Ordinary);
        assert_eq!(
            group.value.expect("proven inline table released").as_str(),
            "{ child = \"leaf\" }"
        );

        let nested_array = render(&["catalog_fixture", "nested_array"]).await;
        assert_eq!(nested_array.sensitivity, SensitivityClass::Unknown);
        assert!(nested_array.value.is_none());

        let array = render(&["catalog_fixture", "array"]).await;
        assert_eq!(array.sensitivity, SensitivityClass::Ordinary);
        assert_eq!(array.value.expect("scalar array released").as_str(), "[true]");

        let overflow = render(&["catalog_fixture", "overflow"]).await;
        assert!(overflow.value.is_none());
        assert_eq!(overflow.sensitivity, SensitivityClass::Unknown);

        let duplicate = render(&["catalog_fixture", "duplicate_table"]).await;
        assert!(duplicate.value.is_none());
        assert_eq!(duplicate.sensitivity, SensitivityClass::Unknown);

        // Values-route path admission rejects protected loader selectors and their ancestor.
        let graph = verify_bindings(Some(&fixture.registry)).expect("verify fixture graph");
        assert!(core
            .capture_value(&scope, &graph, &path(&["config_loader", "path"]))
            .is_err());
        assert!(core
            .capture_value(&scope, &graph, &path(&["config_loader"]))
            .is_err());
    }

    #[tokio::test]
    async fn project_cutoff_view_renders_effective_only_and_withholds_unavailable_origin() {
        let fixture = fixture();
        let metadata = metadata_at(&fixture.graph, &path(&["catalog_fixture", "plain"]))
            .expect("plain metadata");
        let initial = serde_json::json!({
            "catalog_fixture": {
                "plain": "raw",
                "secret": "raw",
                "credential": "raw",
                "group": {"child": "raw"},
                "aggregate": {"secret": "raw"},
                "array": [],
                "nested_array": [],
                "overflow": "raw",
                "duplicate_table": {"child": "raw"}
            }
        })
        .as_object()
        .expect("initial object")
        .clone();
        let scope = Scope::new_root(initial.clone());
        let presentation_owner = fixture.owner.clone();
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, payload| {
                let owner = presentation_owner.clone();
                Box::pin(async move {
                    fixture_present(&owner, payload)?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            })
            .expect("register presentation hook");
        let field_sources: Vec<FieldSourceEvidence> = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: rcode_config_contract::SourceFlags::default(),
            })
            .collect();
        let snapshot = rcode_core::ConfigSnapshot::detached(initial.clone(), 4, 0);
        let view = ProjectCutoffView {
            metadata: metadata.clone(),
            snapshot,
            field_sources: Some(field_sources),
        };
        let rendered = view
            .render(&scope, fixture.graph.clone(), Some(&fixture.registry))
            .await;
        assert_eq!(rendered.sensitivity, SensitivityClass::Ordinary);
        assert_eq!(rendered.pending, None);
        assert_eq!(
            rendered.effective_origin,
            Disclosure::Known(EffectiveOrigin::Global)
        );
        assert_eq!(
            rendered.value.expect("effective value released").as_str(),
            "\"plain-value\""
        );

        let unavailable = ProjectCutoffView {
            metadata,
            snapshot: rcode_core::ConfigSnapshot::detached(serde_json::Map::new(), 4, 0),
            field_sources: None,
        };
        let rendered = unavailable
            .render(&scope, fixture.graph.clone(), Some(&fixture.registry))
            .await;
        assert_eq!(rendered.sensitivity, SensitivityClass::Unknown);
        assert!(rendered.value.is_none());
        assert_eq!(rendered.pending, None);
        assert_eq!(rendered.effective_origin, Disclosure::Withheld);
    }
}
