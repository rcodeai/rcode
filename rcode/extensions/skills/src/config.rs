//! `[skills]` configuration parsing, validation, lexical path resolution, and declaration
//! version derivation (`SKL-API-02`, `SKL-API-03`, `CTR-API-05`, `PROTO-API-15`).

use rcode_core::{
    CountResolver, ConfigDiagnostic, ConfigDocument, ConfigResolutionContext,
    ConfigValueErrorKind, CoreResult, PathExpansion, PathResolver,
};
use rcode_protocol::DataRoot;
use rcode_skills_contract::{
    SkillId, SkillMetadata, SkillSourceId, SkillSourceKind, SkillSourceRef, SkillVersion,
    SkillVisibility,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

pub(crate) const CONFIG_SOURCE_ID: &str = "config";
pub(crate) const DEFAULT_SKILLS_ENABLED: bool = true;
pub(crate) const DEFAULT_ENABLED: bool = true;
pub(crate) const DEFAULT_MAX_DESCRIPTION_CHARS: usize = 4096;
pub(crate) const DEFAULT_MAX_BODY_CHARS: usize = 131072;
pub(crate) const MIN_BUDGET_CHARS: usize = 256;

const SKILL_ID_RULE: &str =
    "use lowercase skill ids matching [a-z0-9][a-z0-9_-]* of length 1 to 64";

#[derive(Clone, Debug)]
pub(crate) struct ParsedSkillItem {
    pub(crate) metadata: SkillMetadata,
    pub(crate) body: String,
    pub(crate) resources_dir: Option<PathBuf>,
}

impl ParsedSkillItem {
    pub(crate) fn skill_metadata(&self) -> SkillMetadata {
        self.metadata.clone()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ParsedSkillsConfig {
    pub(crate) enabled: bool,
    pub(crate) default_enabled: bool,
    pub(crate) max_description_chars: usize,
    pub(crate) max_body_chars: usize,
    pub(crate) trusted_roots: Vec<PathBuf>,
    pub(crate) items: BTreeMap<SkillId, ParsedSkillItem>,
}

impl ParsedSkillsConfig {
    pub(crate) fn defaults() -> Self {
        Self {
            enabled: DEFAULT_SKILLS_ENABLED,
            default_enabled: DEFAULT_ENABLED,
            max_description_chars: DEFAULT_MAX_DESCRIPTION_CHARS,
            max_body_chars: DEFAULT_MAX_BODY_CHARS,
            trusted_roots: Vec::new(),
            items: BTreeMap::new(),
        }
    }

    pub(crate) fn entries(&self) -> Vec<SkillMetadata> {
        self.items.values().map(ParsedSkillItem::skill_metadata).collect()
    }

    pub(crate) fn item(&self, id: &SkillId) -> Option<&ParsedSkillItem> {
        self.items.get(id)
    }
}

fn diagnostic(field: &'static str, code: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new("skills", field, code, guidance)
}

fn has_unsafe_display_char(value: &str) -> bool {
    value
        .chars()
        .any(|character| character.is_control() || matches!(character, '\u{2028}' | '\u{2029}'))
}

fn display_safe(value: &str) -> bool {
    !value.trim().is_empty() && !has_unsafe_display_char(value)
}

fn nonempty_display_safe(value: &str) -> bool {
    !value.is_empty() && !has_unsafe_display_char(value)
}

fn tags_safe(value: &str) -> bool {
    !value.trim().is_empty()
        && value.bytes().all(|byte| byte.is_ascii() && !byte.is_ascii_control())
}

fn budget_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => {
            "use a nonnegative character count or an exact count string such as 4.096k"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "use a decimal count string with one unit such as 4.096k"
        }
        ConfigValueErrorKind::UnsupportedUnit => {
            "use k, m, g, or t"
        }
        ConfigValueErrorKind::InvalidValue => "use a nonnegative character count",
        ConfigValueErrorKind::MissingHome => "use an absolute path",
        ConfigValueErrorKind::Overflow | ConfigValueErrorKind::InexactConversion => {
            "use a character count exactly representable on this platform"
        }
    }
}

fn path_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::MissingHome => {
            "use an absolute path or configure a home directory for ~ expansion"
        }
        _ => "use a valid path string without NUL characters",
    }
}

fn parse_budget(
    section: &serde_json::Map<String, Value>,
    field: &'static str,
    default: usize,
) -> Result<usize, ConfigDiagnostic> {
    let Some(raw) = section.get(field) else {
        return Ok(default);
    };
    let value = CountResolver::new()
        .resolve_usize(raw, field)
        .map_err(|error| {
            diagnostic(
                field,
                error.kind().code(),
                budget_guidance(error.kind()),
            )
        })?;
    if value < MIN_BUDGET_CHARS {
        return Err(diagnostic(
            field,
            "out_of_range",
            "use a value of at least 256 characters",
        ));
    }
    Ok(value)
}

pub(crate) fn normalize_lexically(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    normalized
}

fn parse_path(
    raw: &Value,
    field: &'static str,
    context: &ConfigResolutionContext,
    relative_base: Option<&Path>,
    enforce_relative_root: bool,
) -> Result<PathBuf, ConfigDiagnostic> {
    let Some(text) = raw.as_str() else {
        return Err(diagnostic(field, "type", "use a path string"));
    };
    if text.is_empty() || text.contains('\0') {
        return Err(diagnostic(
            field,
            "invalid_path",
            "use a nonempty path string without NUL characters",
        ));
    }
    if text.starts_with('~')
        && !(text == "~"
            || text.starts_with("~/")
            || (cfg!(windows) && text.starts_with("~\\")))
    {
        return Err(diagnostic(
            field,
            "invalid_path",
            "use an absolute path, a leading ~ home path, or a DataRoot-relative path",
        ));
    }
    let resolved = PathResolver::new(PathExpansion::ExpandHome)
        .resolve(raw, field, context)
        .map_err(|error| diagnostic(field, error.kind().code(), path_guidance(error.kind())))?;
    if resolved.is_relative() {
        if let Some(base) = relative_base {
            return Ok(normalize_lexically(&base.join(&resolved)));
        }
        if !enforce_relative_root {
            return Ok(resolved);
        }
        return Err(diagnostic(
            field,
            "data_root_missing",
            "use an absolute path or ensure an immutable DataRoot is registered before startup",
        ));
    }
    Ok(normalize_lexically(&resolved))
}

fn parse_trusted_roots(
    section: &serde_json::Map<String, Value>,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
    enforce_relative_root: bool,
) -> Result<Vec<PathBuf>, ConfigDiagnostic> {
    let Some(raw) = section.get("trusted_roots") else {
        return Ok(Vec::new());
    };
    let Some(values) = raw.as_array() else {
        return Err(diagnostic(
            "trusted_roots",
            "type",
            "use an array of approved directory path strings",
        ));
    };
    let mut roots = Vec::with_capacity(values.len());
    for value in values {
        roots.push(parse_path(
            value,
            "trusted_roots",
            context,
            data_root.map(|root| root.path()),
            enforce_relative_root,
        )?);
    }
    Ok(roots)
}

fn parse_tags(object: &serde_json::Map<String, Value>) -> Result<Vec<String>, ConfigDiagnostic> {
    let Some(raw) = object.get("tags") else {
        return Ok(Vec::new());
    };
    let Some(values) = raw.as_array() else {
        return Err(diagnostic("items.tags", "type", "use an array of tag strings"));
    };
    let mut tags = Vec::with_capacity(values.len());
    let mut seen = BTreeSet::new();
    for value in values {
        let Some(tag) = value.as_str() else {
            return Err(diagnostic("items.tags", "type", "use an array of tag strings"));
        };
        if !tags_safe(tag) {
            return Err(diagnostic(
                "items.tags",
                "invalid_tag",
                "use nonempty unique ASCII display-safe tag strings",
            ));
        }
        if !seen.insert(tag.to_owned()) {
            return Err(diagnostic(
                "items.tags",
                "duplicate_tag",
                "remove duplicate tags from each skill item",
            ));
        }
        tags.push(tag.to_owned());
    }
    Ok(tags)
}

fn parse_allowed_tools(
    object: &serde_json::Map<String, Value>,
) -> Result<Option<Vec<String>>, ConfigDiagnostic> {
    let Some(raw) = object.get("allowed_tools") else {
        return Ok(None);
    };
    let Some(values) = raw.as_array() else {
        return Err(diagnostic(
            "items.allowed_tools",
            "type",
            "use an array of advisory tool-name strings",
        ));
    };
    let mut tools = Vec::with_capacity(values.len());
    for value in values {
        let Some(tool) = value.as_str() else {
            return Err(diagnostic(
                "items.allowed_tools",
                "type",
                "use an array of advisory tool-name strings",
            ));
        };
        if !nonempty_display_safe(tool) {
            return Err(diagnostic(
                "items.allowed_tools",
                "invalid_tool",
                "use nonempty display-safe advisory tool names",
            ));
        }
        tools.push(tool.to_owned());
    }
    Ok(Some(tools))
}

fn parse_metadata(
    object: &serde_json::Map<String, Value>,
) -> Result<BTreeMap<String, String>, ConfigDiagnostic> {
    let Some(raw) = object.get("metadata") else {
        return Ok(BTreeMap::new());
    };
    let Some(entries) = raw.as_object() else {
        return Err(diagnostic(
            "items.metadata",
            "type",
            "use a table of non-secret string key/value parameters",
        ));
    };
    let mut metadata = BTreeMap::new();
    for (key, value) in entries {
        let Some(value) = value.as_str() else {
            return Err(diagnostic(
                "items.metadata",
                "type",
                "use string values in skill metadata parameters",
            ));
        };
        if !nonempty_display_safe(key) || has_unsafe_display_char(value) {
            return Err(diagnostic(
                "items.metadata",
                "invalid_metadata",
                "use nonempty display-safe keys and display-safe non-secret string values",
            ));
        }
        metadata.insert(key.clone(), value.to_owned());
    }
    Ok(metadata)
}

fn parse_visibility(
    object: &serde_json::Map<String, Value>,
) -> Result<SkillVisibility, ConfigDiagnostic> {
    match object.get("visibility") {
        None => Ok(SkillVisibility::Listed),
        Some(Value::String(value)) if value == "listed" => Ok(SkillVisibility::Listed),
        Some(Value::String(value)) if value == "hidden" => Ok(SkillVisibility::Hidden),
        Some(_) => Err(diagnostic(
            "items.visibility",
            "invalid_value",
            "use either listed or hidden for visibility",
        )),
    }
}

fn parse_optional_bool(
    object: &serde_json::Map<String, Value>,
    field: &'static str,
) -> Result<Option<bool>, ConfigDiagnostic> {
    match object.get(field) {
        None => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(diagnostic(field, "type", "use a boolean value")),
    }
}

fn parse_required_text(
    object: &serde_json::Map<String, Value>,
    key: &str,
    field: &'static str,
    guidance: &'static str,
) -> Result<String, ConfigDiagnostic> {
    let Some(raw) = object.get(key) else {
        return Err(diagnostic(field, "missing_field", guidance));
    };
    let Some(text) = raw.as_str() else {
        return Err(diagnostic(field, "type", guidance));
    };
    if !display_safe(text) {
        return Err(diagnostic(field, "invalid_text", guidance));
    }
    Ok(text.to_owned())
}

fn parse_optional_text(
    object: &serde_json::Map<String, Value>,
    key: &str,
    field: &'static str,
    guidance: &'static str,
) -> Result<Option<String>, ConfigDiagnostic> {
    match object.get(key) {
        None => Ok(None),
        Some(Value::String(text)) if nonempty_display_safe(text) => Ok(Some(text.clone())),
        Some(_) => Err(diagnostic(field, "invalid_text", guidance)),
    }
}

fn update_field(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn option_field(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(text) => {
            hasher.update([1u8]);
            update_field(hasher, text.as_bytes());
        }
        None => hasher.update([0u8]),
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_inline_version(
    id: &str,
    name: &str,
    description: &str,
    tags: &[String],
    when_to_use: Option<&str>,
    allowed_tools: Option<&[String]>,
    metadata: &BTreeMap<String, String>,
    visibility: SkillVisibility,
    enabled: bool,
    has_resources: bool,
    body: &str,
) -> String {
    let mut hasher = Sha256::new();
    update_field(&mut hasher, b"rcode-skills-inline-v1");
    update_field(&mut hasher, id.as_bytes());
    update_field(&mut hasher, name.as_bytes());
    update_field(&mut hasher, description.as_bytes());
    hasher.update((tags.len() as u64).to_le_bytes());
    for tag in tags {
        update_field(&mut hasher, tag.as_bytes());
    }
    option_field(&mut hasher, when_to_use);
    match allowed_tools {
        Some(tools) => {
            hasher.update([1u8]);
            hasher.update((tools.len() as u64).to_le_bytes());
            for tool in tools {
                update_field(&mut hasher, tool.as_bytes());
            }
        }
        None => hasher.update([0u8]),
    }
    hasher.update((metadata.len() as u64).to_le_bytes());
    for (key, value) in metadata {
        update_field(&mut hasher, key.as_bytes());
        update_field(&mut hasher, value.as_bytes());
    }
    update_field(
        &mut hasher,
        match visibility {
            SkillVisibility::Listed => b"listed",
            SkillVisibility::Hidden => b"hidden",
        },
    );
    update_field(&mut hasher, if enabled { b"enabled" } else { b"disabled" });
    update_field(&mut hasher, if has_resources { b"resources" } else { b"no_resources" });
    update_field(&mut hasher, body.as_bytes());
    let digest = hasher.finalize();
    let mut version = String::with_capacity(64);
    use std::fmt::Write as _;
    for &byte in digest.iter() {
        let _ = write!(&mut version, "{byte:02x}");
    }
    version
}

pub(crate) fn parse_config(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
    enforce_relative_root: bool,
) -> Result<ParsedSkillsConfig, ConfigDiagnostic> {
    let Some(section_value) = document.get("skills") else {
        return Ok(ParsedSkillsConfig::defaults());
    };
    if section_value.is_null() {
        return Err(diagnostic(
            "skills",
            "null_section",
            "omit [skills] or use a table; null is not accepted",
        ));
    }
    let Some(section) = section_value.as_object() else {
        return Err(diagnostic("skills", "type", "use a [skills] table"));
    };
    for key in section.keys() {
        if !matches!(
            key.as_str(),
            "enabled"
                | "default_enabled"
                | "max_description_chars"
                | "max_body_chars"
                | "trusted_roots"
                | "items"
        ) {
            return Err(diagnostic(
                "skills",
                "unknown_field",
                "remove unsupported keys from [skills]; allowed keys are enabled, default_enabled, max_description_chars, max_body_chars, trusted_roots, and items",
            ));
        }
    }
    let enabled = match section.get("enabled") {
        None => DEFAULT_SKILLS_ENABLED,
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(diagnostic(
                "enabled",
                "type",
                "use a boolean value for enabled",
            ))
        }
    };
    let default_enabled = match section.get("default_enabled") {
        None => DEFAULT_ENABLED,
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(diagnostic(
                "default_enabled",
                "type",
                "use a boolean value for default_enabled",
            ))
        }
    };
    let max_description_chars = parse_budget(
        section,
        "max_description_chars",
        DEFAULT_MAX_DESCRIPTION_CHARS,
    )?;
    let max_body_chars = parse_budget(section, "max_body_chars", DEFAULT_MAX_BODY_CHARS)?;
    let trusted_roots = parse_trusted_roots(section, context, data_root, enforce_relative_root)?;

    let source_id = SkillSourceId::new(CONFIG_SOURCE_ID).map_err(|_| {
        diagnostic(
            "skills",
            "invalid_source",
            "configure the canonical config skill source identifier",
        )
    })?;
    let source = SkillSourceRef {
        source_id: source_id.clone(),
        kind: SkillSourceKind::Inline,
        trusted_origin: true,
        origin_label: None,
        workspace: None,
    };

    let mut items = BTreeMap::new();
    if let Some(raw_items) = section.get("items") {
        let Some(item_objects) = raw_items.as_object() else {
            return Err(diagnostic(
                "items",
                "type",
                "use a table of skill items keyed by lowercase skill identifier",
            ));
        };
        for (raw_id, raw_item) in item_objects {
            let id = SkillId::new(raw_id.clone()).map_err(|_| {
                diagnostic("items", "invalid_id", SKILL_ID_RULE)
            })?;
            let Some(object) = raw_item.as_object() else {
                return Err(diagnostic(
                    "items",
                    "type",
                    "use a table for each skill item with a required inline body",
                ));
            };
            let item = parse_item(
                id.clone(),
                object,
                &source,
                default_enabled,
                max_body_chars,
                context,
                data_root.map(|root| root.path()),
                enforce_relative_root,
            )?;
            items.insert(id, item);
        }
    }

    Ok(ParsedSkillsConfig {
        enabled,
        default_enabled,
        max_description_chars,
        max_body_chars,
        trusted_roots,
        items,
    })
}

#[allow(clippy::too_many_arguments)]
fn parse_item(
    id: SkillId,
    object: &serde_json::Map<String, Value>,
    source: &SkillSourceRef,
    default_enabled: bool,
    max_body_chars: usize,
    context: &ConfigResolutionContext,
    relative_base: Option<&Path>,
    enforce_relative_root: bool,
) -> Result<ParsedSkillItem, ConfigDiagnostic> {
    for key in object.keys() {
        if matches!(key.as_str(), "source" | "path" | "trusted") {
            return Err(diagnostic(
                "items",
                "unknown_field",
                "remove unsupported legacy source, path, and trusted item fields; use inline body with optional resources_dir",
            ));
        }
        if !matches!(
            key.as_str(),
            "body"
                | "resources_dir"
                | "enabled"
                | "name"
                | "description"
                | "version"
                | "tags"
                | "when_to_use"
                | "allowed_tools"
                | "metadata"
                | "visibility"
        ) {
            return Err(diagnostic(
                "items",
                "unknown_field",
                "use only body, resources_dir, enabled, name, description, version, tags, when_to_use, allowed_tools, metadata, and visibility",
            ));
        }
    }
    let body = match object.get("body") {
        None => {
            return Err(diagnostic(
                "items.body",
                "missing_field",
                "add a required inline body string to each skill item",
            ))
        }
        Some(Value::String(body)) => body.clone(),
        Some(_) => {
            return Err(diagnostic(
                "items.body",
                "type",
                "use a string for the inline skill body",
            ))
        }
    };
    if body.chars().count() > max_body_chars {
        return Err(diagnostic(
            "items.body",
            "body_too_large",
            "reduce the inline body to at most skills.max_body_chars",
        ));
    }
    let name = parse_required_text(
        object,
        "name",
        "items.name",
        "add a nonempty single-line display-safe name",
    )?;
    let description = parse_required_text(
        object,
        "description",
        "items.description",
        "add a nonempty display-safe description",
    )?;
    let version = match object.get("version") {
        None => None,
        Some(Value::String(version)) => {
            if version.is_empty()
                || version.len() > 128
                || has_unsafe_display_char(version)
            {
                return Err(diagnostic(
                    "items.version",
                    "invalid_version",
                    "use a 1 to 128 byte display-safe version without control characters",
                ));
            }
            Some(version.clone())
        }
        Some(_) => {
            return Err(diagnostic(
                "items.version",
                "type",
                "use a display-safe version string",
            ))
        }
    };
    let enabled = parse_optional_bool(object, "enabled")?.unwrap_or(default_enabled);
    let visibility = parse_visibility(object)?;
    let tags = parse_tags(object)?;
    let when_to_use = parse_optional_text(
        object,
        "when_to_use",
        "items.when_to_use",
        "use a nonempty single-line display-safe guidance sentence",
    )?;
    let allowed_tools = parse_allowed_tools(object)?;
    let metadata = parse_metadata(object)?;
    let resources_dir = match object.get("resources_dir") {
        None => None,
        Some(value) => Some(parse_path(
            value,
            "items.resources_dir",
            context,
            relative_base,
            enforce_relative_root,
        )?),
    };
    let has_resources = resources_dir.is_some();
    let version_text = match version {
        Some(version) => version,
        None => compute_inline_version(
            id.as_str(),
            &name,
            &description,
            &tags,
            when_to_use.as_deref(),
            allowed_tools.as_deref(),
            &metadata,
            visibility,
            enabled,
            has_resources,
            &body,
        ),
    };
    let version = SkillVersion::new(version_text).map_err(|_| {
        diagnostic(
            "items.version",
            "invalid_version",
            "use a valid display-safe version token",
        )
    })?;
    let metadata = SkillMetadata {
        id: id.clone(),
        source: source.clone(),
        version,
        name: name.clone(),
        description: description.clone(),
        tags: tags.clone(),
        when_to_use: when_to_use.clone(),
        allowed_tools: allowed_tools.clone(),
        metadata: metadata.clone(),
        has_resources,
        enabled,
        visibility,
    };
    Ok(ParsedSkillItem {
        metadata,
        body,
        resources_dir,
    })
}

/// Parses an isolated project layer's inline `skills.items` declarations using trusted global
/// scalar defaults and `canonical_cwd` as the relative `resources_dir` base (`SKL-API-03`).
/// Project scalar/`trusted_roots` overrides are ignored. Items whose `ws-` ID is invalid, collide
/// with an accepted global ID, or fail item field validation are omitted individually.
pub(crate) fn parse_project_items(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    global_config: &ParsedSkillsConfig,
    canonical_cwd: &Path,
    source_id: &SkillSourceId,
) -> Result<Vec<ParsedSkillItem>, ConfigDiagnostic> {
    let Some(section_value) = document.get("skills") else {
        return Ok(Vec::new());
    };
    let Some(section) = section_value.as_object() else {
        return Err(diagnostic("skills", "type", "use a [skills] table"));
    };
    let Some(raw_items) = section.get("items") else {
        return Ok(Vec::new());
    };
    let Some(item_objects) = raw_items.as_object() else {
        return Err(diagnostic(
            "items",
            "type",
            "use a table of skill items keyed by lowercase skill identifier",
        ));
    };
    let source = SkillSourceRef {
        source_id: source_id.clone(),
        kind: SkillSourceKind::Inline,
        trusted_origin: true,
        origin_label: None,
        workspace: Some(canonical_cwd.to_path_buf()),
    };
    let mut items = Vec::new();
    for (raw_id, raw_item) in item_objects {
        let Ok(id) = SkillId::new(format!("ws-{raw_id}")) else {
            continue;
        };
        if global_config.items.contains_key(&id) {
            continue;
        }
        let Some(object) = raw_item.as_object() else {
            continue;
        };
        if let Ok(item) = parse_item(
            id,
            object,
            &source,
            global_config.default_enabled,
            global_config.max_body_chars,
            context,
            Some(canonical_cwd),
            true,
        ) {
            items.push(item);
        }
    }
    Ok(items)
}

pub(crate) fn clone_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

pub(crate) fn parse_snapshot(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
) -> CoreResult<ParsedSkillsConfig> {
    parse_config(document, context, data_root, true)
        .map_err(|diagnostic| rcode_core::CoreError::Config(diagnostic.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn document(value: Value) -> ConfigDocument {
        value.as_object().expect("test document object").clone()
    }

    fn item(value: Value) -> Value {
        value
    }

    #[test]
    fn w07_project_items_prefix_collision_and_global_policy() {
        let context = ConfigResolutionContext::new(None);
        let data_root = DataRoot::new(std::path::PathBuf::from("/immutable-data-root"))
            .expect("absolute data root");
        let global_doc = document(json!({
            "skills": {
                "default_enabled": false,
                "max_body_chars": 300,
                "trusted_roots": ["rel-root"],
                "items": {
                    "ws-x": { "body": "global body", "name": "Global X", "description": "Global X" },
                    "plain": { "body": "plain body", "name": "Plain", "description": "Plain" }
                }
            }
        }));
        let global = parse_config(&global_doc, &context, Some(&data_root), true)
            .expect("global config parses");
        assert_eq!(
            global.trusted_roots,
            vec![PathBuf::from("/immutable-data-root/rel-root")]
        );
        let plain_key = SkillId::new("plain").expect("valid global id");
        let global_plain = global.items.get(&plain_key).expect("global plain item");
        assert!(global_plain.metadata.source.workspace.is_none());
        assert_eq!(
            global_plain.metadata.source.source_id.as_str(),
            CONFIG_SOURCE_ID
        );
        assert!(!global_plain.metadata.enabled);

        let long_ok = "b".repeat(61);
        let too_long = "c".repeat(62);
        let mut project_doc = document(json!({
            "skills": {
                "enabled": false,
                "default_enabled": true,
                "max_body_chars": 100000,
                "trusted_roots": ["/project/override"],
                "items": {
                    "x": item(json!({ "body": "project x", "name": "PX", "description": "PX" })),
                    "y": item(json!({
                        "body": "z".repeat(280),
                        "name": "PY",
                        "description": "PY",
                        "resources_dir": "rel/../res"
                    })),
                    "Bad": item(json!({ "body": "b", "name": "Bad", "description": "Bad" })),
                    "nobody": item(json!({ "name": "N", "description": "N" })),
                    "legacy": item(json!({ "body": "b", "name": "L", "description": "L", "source": "disk" })),
                    "explicit": item(json!({
                        "body": "ok",
                        "name": "E",
                        "description": "E",
                        "enabled": true,
                        "resources_dir": "/tmp//ws-test/./abs"
                    })),
                    "big": item(json!({ "body": "q".repeat(301), "name": "B", "description": "B" }))
                }
            }
        }));
        {
            let project_items = project_doc["skills"]["items"]
                .as_object_mut()
                .expect("project items object");
            project_items.insert(
                long_ok.clone(),
                item(json!({ "body": "long", "name": "L", "description": "L" })),
            );
            project_items.insert(
                too_long,
                item(json!({ "body": "t", "name": "T", "description": "T" })),
            );
        }
        let source_id = SkillSourceId::new("ws-cwd-layer").expect("valid source id");
        let cwd = Path::new("/canonical/workspace-a");
        let items = parse_project_items(&project_doc, &context, &global, cwd, &source_id)
            .expect("project items parse");
        let ids: Vec<&str> = items.iter().map(|item| item.metadata.id.as_str()).collect();
        let long_id = format!("ws-{long_ok}");
        assert_eq!(ids, vec![long_id.as_str(), "ws-explicit", "ws-y"]);
        for parsed in &items {
            assert!(parsed.metadata.id.as_str().starts_with("ws-"));
            assert_eq!(parsed.metadata.source.source_id, source_id);
            assert_eq!(
                parsed.metadata.source.workspace.as_deref(),
                Some(cwd)
            );
            assert!(parsed.metadata.source.trusted_origin);
            assert!(parsed.metadata.version.as_str().len() == 64);
        }
        let y = items.iter().find(|i| i.metadata.id.as_str() == "ws-y").unwrap();
        assert!(!y.metadata.enabled, "project default_enabled must not override global");
        assert!(y.metadata.has_resources);
        assert_eq!(y.resources_dir.as_deref(), Some(Path::new("/canonical/workspace-a/res")));
        assert_eq!(y.body.chars().count(), 280);
        let explicit = items.iter().find(|i| i.metadata.id.as_str() == "ws-explicit").unwrap();
        assert!(explicit.metadata.enabled);
        assert_eq!(explicit.resources_dir.as_deref(), Some(Path::new("/tmp/ws-test/abs")));

        let empty_doc = ConfigDocument::new();
        assert!(parse_project_items(&empty_doc, &context, &global, cwd, &source_id)
            .expect("absent skills ok")
            .is_empty());
    }

    #[test]
    fn w07_global_relative_resources_dir_still_requires_data_root() {
        let context = ConfigResolutionContext::new(None);
        let doc = document(json!({
            "skills": {
                "items": {
                    "g": {
                        "body": "b",
                        "name": "G",
                        "description": "G",
                        "resources_dir": "relative/res"
                    }
                }
            }
        }));
        assert!(parse_config(&doc, &context, None, true).is_err());
    }
}
