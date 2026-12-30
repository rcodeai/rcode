//! Merges runtime introspection and static AST metadata into deterministic `ReferenceDoc`.

#![forbid(unsafe_code)]

use crate::ast::{AstMetadata, EnumAst, ExtensionAst, StructAst};
use crate::model::{
    ConfigFieldDoc, ConfigSectionDoc, ProtectedPathDoc, ReferenceDoc, RestartFieldDoc,
};
use crate::runtime::{RuntimePresentation, RuntimeSnapshot};
use rcode_config_contract::MemberSelection;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const CANONICAL_SECTION_ORDER: &[&str] = &[
    "llm_providers",
    "llm_balancer",
    "vault",
    "agent_runtime",
    "context_management",
    "tool_runtime",
    "shell",
    "session_store",
    "frontend",
    "frontend.cli",
    "frontend.daemon",
    "config_loader",
    "observability",
];

fn section_for_path(segments: &[String]) -> String {
    if segments.is_empty() {
        return "root".to_string();
    }
    if segments[0] == "frontend" && segments.len() >= 2 {
        if segments[1] == "cli" {
            return "frontend.cli".to_string();
        }
        if segments[1] == "daemon" {
            return "frontend.daemon".to_string();
        }
        return "frontend".to_string();
    }
    segments[0].clone()
}

fn extension_for_section(section: &str) -> Option<&'static str> {
    match section {
        "llm_providers" => Some("llm_providers"),
        "llm_balancer" => Some("llm_balancer"),
        "vault" => Some("vault"),
        "agent_runtime" => Some("agent_runtime"),
        "context_management" => Some("context_management"),
        "tool_runtime" | "shell" => Some("tool_runtime"),
        "session_store" => Some("session_store"),
        "frontend" | "frontend.cli" => Some("frontend_cli"),
        "frontend.daemon" => Some("frontend_daemon"),
        "config_loader" => Some("config_loader"),
        "observability" => Some("observability"),
        _ => None,
    }
}

fn root_struct_for_section(section: &str) -> &'static [&'static str] {
    match section {
        "llm_providers" => &["LlmProvidersConfig"],
        "llm_balancer" => &["BalancerConfig", "Config"],
        "vault" => &["VaultConfig", "VaultSettings"],
        "agent_runtime" => &["AgentRuntimeConfig"],
        "context_management" => &["ContextConfig"],
        "tool_runtime" => &["ToolRuntimeConfig"],
        "shell" => &["ShellConfig"],
        "session_store" => &["SessionStoreConfig"],
        "frontend" => &["FrontendConfig", "SharedFrontendConfig", "SharedFrontendTemplates"],
        "frontend.cli" => &["CliConfig", "FrontendCliConfig"],
        "frontend.daemon" => &["DaemonConfig"],
        "config_loader" => &["ConfigLoaderConfig"],
        "observability" => &["ObservabilityConfig"],
        _ => &[],
    }
}

/// Normalizes host-specific home/temp directory prefixes into `~` or `~/...` with `/` separators.
pub fn normalize_host_paths(input: &str, host_prefixes: &[String]) -> String {
    let mut out = input.to_string();
    let mut prefixes: Vec<String> = host_prefixes
        .iter()
        .filter(|p| !p.is_empty())
        .flat_map(|p| {
            let clean = p.trim_end_matches(['/', '\\']).to_string();
            let fwd = clean.replace('\\', "/");
            let bck = clean.replace('/', "\\");
            let mut list = vec![clean, fwd, bck];
            list.sort();
            list.dedup();
            list
        })
        .collect();
    // Replace longest prefixes first so `<root>/home` matches before `<root>`.
    prefixes.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));

    for prefix in prefixes {
        if out.contains(&prefix) {
            out = replace_prefix_with_tilde(&out, &prefix);
        }
    }
    out
}

fn replace_prefix_with_tilde(input: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find(prefix) {
        out.push_str(&rest[..idx]);
        let after = &rest[idx + prefix.len()..];
        let mut norm_tail = String::new();
        let mut consumed = 0;
        for ch in after.chars() {
            if matches!(ch, '"' | '\'' | ' ' | '\t' | '\n' | '\r' | ',' | ')' | ']' | '}') {
                break;
            }
            norm_tail.push(if ch == '\\' { '/' } else { ch });
            consumed += ch.len_utf8();
        }
        out.push('~');
        out.push_str(&norm_tail);
        rest = &after[consumed..];
    }
    out.push_str(rest);
    out
}

/// Builds the complete deterministic `ReferenceDoc` from runtime and AST snapshots.
pub fn build_reference_doc(
    runtime: RuntimeSnapshot,
    ast: AstMetadata,
    real_home: Option<&Path>,
) -> ReferenceDoc {
    let mut host_prefixes = vec![
        runtime.temp_home.to_string_lossy().to_string(),
        runtime.temp_root.to_string_lossy().to_string(),
    ];
    if let Some(home) = real_home {
        host_prefixes.push(home.to_string_lossy().to_string());
    }

    let protected_set: BTreeSet<String> = runtime
        .protected_entries
        .iter()
        .map(|e| e.path.clone())
        .collect();

    let mut section_presentations: BTreeMap<String, Vec<&RuntimePresentation>> = BTreeMap::new();
    for pres in &runtime.presentations {
        let section = section_for_path(&pres.segments);
        section_presentations.entry(section).or_default().push(pres);
    }

    let mut section_protected: BTreeMap<String, Vec<ProtectedPathDoc>> = BTreeMap::new();
    for entry in &runtime.protected_entries {
        let segs: Vec<String> = entry.path.split('.').map(str::to_string).collect();
        let section = section_for_path(&segs);
        section_protected
            .entry(section)
            .or_default()
            .push(entry.clone());
    }

    // Include every section seen in runtime or canonical order.
    let mut ordered_sections: Vec<String> = CANONICAL_SECTION_ORDER
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    for key in section_presentations.keys().chain(section_protected.keys()) {
        if !ordered_sections.contains(key) {
            ordered_sections.push(key.clone());
        }
    }

    let mut sections = Vec::new();
    let mut restart_fields = Vec::new();

    for section_name in ordered_sections {
        let ext_dir = extension_for_section(&section_name);
        let ext_ast = ext_dir.and_then(|d| ast.extension_by_dir.get(d));
        let owner_ast = ext_ast.and_then(|ea| {
            ea.owners
                .get(&section_name)
                .or_else(|| ea.owners.values().next())
        });

        let mut fields = Vec::new();
        if let Some(mut pres_list) = section_presentations.remove(&section_name) {
            pres_list.sort_by(|a, b| a.path.cmp(&b.path));
            for pres in pres_list {
                let field_doc = build_field_doc(
                    pres,
                    ext_ast,
                    &ast.shared_structs,
                    &ast.shared_enums,
                    &section_name,
                    &protected_set,
                    &host_prefixes,
                );
                if let Some(comparator_id) = &field_doc.restart_comparator {
                    restart_fields.push(RestartFieldDoc {
                        path: field_doc.path.clone(),
                        section: section_name.clone(),
                        comparator_id: comparator_id.clone(),
                        description: field_doc
                            .doc
                            .clone()
                            .or_else(|| field_doc.presentation_description.clone()),
                    });
                }
                fields.push(field_doc);
            }
        }

        let mut protected_paths = section_protected.remove(&section_name).unwrap_or_default();
        protected_paths.sort_by(|a, b| a.path.cmp(&b.path));

        let owner = owner_ast
            .map(|o| o.owner.clone())
            .or_else(|| ext_dir.map(str::to_string))
            .unwrap_or_else(|| section_name.clone());

        sections.push(ConfigSectionDoc {
            name: section_name,
            owner,
            extension_dir: ext_dir.map(str::to_string),
            validator_id: owner_ast.map(|o| o.validator_id.clone()),
            section_absent: owner_ast.map(|o| o.section_absent.clone()),
            section_null: owner_ast.map(|o| o.section_null.clone()),
            partial_section: owner_ast.map(|o| o.partial_section.clone()),
            unknown_fields: owner_ast.map(|o| o.unknown_fields.clone()),
            fields,
            protected_paths,
        });
    }

    restart_fields.sort_by(|a, b| a.path.cmp(&b.path));

    let mut commands = runtime.commands;
    commands.sort_by(|a, b| a.name.cmp(&b.name));

    let mut status_placeholders = runtime.status_placeholders;
    status_placeholders.sort_by(|a, b| a.key.cmp(&b.key));

    let mut guide_sources = runtime.guide_sources;
    guide_sources.sort_by(|a, b| a.path.cmp(&b.path));

    let mut public_tools = runtime.public_tools;
    public_tools.sort();

    let mut public_virtual_prefixes = runtime.public_virtual_prefixes;
    public_virtual_prefixes.sort();

    ReferenceDoc {
        schema_version: 1,
        sections,
        restart_fields,
        preset_defaults: ast.preset_defaults,
        extensions: ast.extensions,
        commands,
        status_placeholders,
        guide_sources,
        public_tools,
        public_virtual_prefixes,
        operation_message_kinds: ast.operation_message_kinds,
    }
}

fn build_field_doc(
    pres: &RuntimePresentation,
    ext_ast: Option<&ExtensionAst>,
    shared_structs: &BTreeMap<String, StructAst>,
    shared_enums: &BTreeMap<String, EnumAst>,
    section_name: &str,
    protected_set: &BTreeSet<String>,
    host_prefixes: &[String],
) -> ConfigFieldDoc {
    let field_name = pres
        .segments
        .last()
        .cloned()
        .unwrap_or_else(|| pres.name.clone());
    let ast_meta = ext_ast.and_then(|ea| ea.field_meta.get(&pres.path));

    let (root_struct, struct_field) = ext_ast
        .map(|ea| lookup_field_in_section(ea, section_name, &pres.segments))
        .unwrap_or((None, None));

    let mut rust_type = struct_field.map(|sf| sf.rust_type.clone());
    let mut enum_values = pres.enum_values.clone();
    if enum_values.is_empty() {
        if let Some(rt) = rust_type.as_deref() {
            enum_values = lookup_enum_variants(ext_ast, shared_enums, rt);
        }
    }

    let doc = struct_field.and_then(|sf| sf.doc.clone());
    let default = pres
        .default
        .as_deref()
        .map(|v| normalize_host_paths(v, host_prefixes));
    let effective = pres
        .effective
        .as_deref()
        .map(|v| normalize_host_paths(v, host_prefixes));
    let apply = pres
        .apply
        .clone()
        .or_else(|| ast_meta.and_then(|m| m.apply.clone()));
    let protected = protected_set.contains(&pres.path);

    let selection = pres.member_selection.or(pres.member_schema);
    let children = match (selection, ext_ast) {
        (Some(sel), Some(ea)) => build_member_children(
            &pres.path,
            sel,
            ea,
            shared_structs,
            shared_enums,
            struct_field.map(|sf| sf.rust_type.as_str()),
            root_struct,
            protected_set,
        ),
        (Some(sel), None) => build_member_children_plain(&pres.path, sel, protected_set),
        (None, _) => Vec::new(),
    };

    if rust_type.is_none() && pres.syntax.as_deref() == Some("bool") {
        rust_type = Some("bool".to_string());
    }

    ConfigFieldDoc {
        path: pres.path.clone(),
        name: field_name,
        rust_type,
        syntax: pres.syntax.clone(),
        input_syntax: pres.input_syntax.clone(),
        enum_values,
        default,
        effective,
        apply,
        restart_comparator: pres.restart_comparator.clone(),
        absent_policy: ast_meta.and_then(|m| m.absent_policy.clone()),
        null_policy: ast_meta.and_then(|m| m.null_policy.clone()),
        disclosure: ast_meta.and_then(|m| m.disclosure.clone()),
        sensitivity: ast_meta.and_then(|m| m.sensitivity.clone()),
        protected,
        hidden: false,
        doc,
        presentation_description: Some(pres.description.clone()),
        children,
    }
}

fn lookup_field_in_section<'a>(
    ext_ast: &'a ExtensionAst,
    section_name: &str,
    segments: &[String],
) -> (Option<&'a StructAst>, Option<&'a crate::ast::StructFieldAst>) {
    let field_key = segments.last().map(String::as_str).unwrap_or("");
    for struct_name in root_struct_for_section(section_name) {
        if let Some(s) = ext_ast.structs.get(*struct_name) {
            if let Some(f) = s.fields.get(field_key) {
                return (Some(s), Some(f));
            }
        }
    }
    // Fallback: search structs matching `*Config` for the exact field key.
    for (name, s) in &ext_ast.structs {
        if name.ends_with("Config") {
            if let Some(f) = s.fields.get(field_key) {
                return (Some(s), Some(f));
            }
        }
    }
    (None, None)
}

fn lookup_enum_variants(
    ext_ast: Option<&ExtensionAst>,
    shared_enums: &BTreeMap<String, EnumAst>,
    rust_type: &str,
) -> Vec<String> {
    let inner = unwrap_container_type(rust_type);
    ext_ast
        .and_then(|ea| ea.enums.get(inner))
        .or_else(|| shared_enums.get(inner))
        .map(|e| e.variants.clone())
        .unwrap_or_default()
}

fn unwrap_container_type(rust_type: &str) -> &str {
    let trimmed = rust_type.trim();
    for wrapper in ["Option<", "Vec<", "BTreeMap<String, ", "HashMap<String, "] {
        if let Some(rest) = trimmed.strip_prefix(wrapper) {
            if let Some(inner) = rest.strip_suffix('>') {
                return unwrap_container_type(inner);
            }
        }
    }
    trimmed.rsplit("::").next().unwrap_or(trimmed)
}

fn build_member_children(
    base_path: &str,
    selection: MemberSelection,
    ext_ast: &ExtensionAst,
    shared_structs: &BTreeMap<String, StructAst>,
    shared_enums: &BTreeMap<String, EnumAst>,
    parent_type: Option<&str>,
    _root_struct: Option<&StructAst>,
    protected_set: &BTreeSet<String>,
) -> Vec<ConfigFieldDoc> {
    let child_struct = parent_type.map(unwrap_container_type).and_then(|name| {
        ext_ast
            .structs
            .get(name)
            .or_else(|| shared_structs.get(name))
    });

    match selection {
        MemberSelection::Scalar | MemberSelection::Hidden => Vec::new(),
        MemberSelection::Map(inner) => {
            let map_path = format!("{base_path}.<id>");
            build_member_children(
                &map_path,
                *inner,
                ext_ast,
                shared_structs,
                shared_enums,
                parent_type,
                None,
                protected_set,
            )
        }
        MemberSelection::Array(inner) => {
            let arr_path = format!("{base_path}[]");
            build_member_children(
                &arr_path,
                *inner,
                ext_ast,
                shared_structs,
                shared_enums,
                parent_type,
                None,
                protected_set,
            )
        }
        MemberSelection::Fields(entries) => entries
            .iter()
            .map(|(name, child_sel)| {
                let path = format!("{base_path}.{name}");
                let sf = child_struct.and_then(|s| s.fields.get(*name)).or_else(|| {
                    // Fallback search for matching field docs on structs inside the extension or shared protocol.
                    ext_ast
                        .structs
                        .values()
                        .chain(shared_structs.values())
                        .find_map(|s| {
                            if s.fields.len() >= entries.len().saturating_sub(2)
                                && entries
                                    .iter()
                                    .filter(|(k, _)| s.fields.contains_key(*k))
                                    .count()
                                    >= 2
                            {
                                s.fields.get(*name)
                            } else {
                                None
                            }
                        })
                });
                let hidden = child_sel.is_hidden();
                let rust_type = sf.map(|f| f.rust_type.clone());
                let enum_values = rust_type
                    .as_deref()
                    .map(|rt| lookup_enum_variants(Some(ext_ast), shared_enums, rt))
                    .unwrap_or_default();
                let sub_children = if hidden {
                    Vec::new()
                } else {
                    build_member_children(
                        &path,
                        *child_sel,
                        ext_ast,
                        shared_structs,
                        shared_enums,
                        sf.map(|f| f.rust_type.as_str()),
                        None,
                        protected_set,
                    )
                };
                ConfigFieldDoc {
                    path: path.clone(),
                    name: (*name).to_string(),
                    rust_type,
                    syntax: None,
                    input_syntax: None,
                    enum_values,
                    default: None,
                    effective: None,
                    apply: None,
                    restart_comparator: None,
                    absent_policy: None,
                    null_policy: None,
                    disclosure: None,
                    sensitivity: None,
                    protected: protected_set.contains(&path),
                    hidden,
                    doc: sf.and_then(|f| f.doc.clone()),
                    presentation_description: None,
                    children: sub_children,
                }
            })
            .collect(),
    }
}

fn build_member_children_plain(
    base_path: &str,
    selection: MemberSelection,
    protected_set: &BTreeSet<String>,
) -> Vec<ConfigFieldDoc> {
    match selection {
        MemberSelection::Scalar | MemberSelection::Hidden => Vec::new(),
        MemberSelection::Map(inner) => {
            build_member_children_plain(&format!("{base_path}.<id>"), *inner, protected_set)
        }
        MemberSelection::Array(inner) => {
            build_member_children_plain(&format!("{base_path}[]"), *inner, protected_set)
        }
        MemberSelection::Fields(entries) => entries
            .iter()
            .map(|(name, child_sel)| {
                let path = format!("{base_path}.{name}");
                let hidden = child_sel.is_hidden();
                ConfigFieldDoc {
                    path: path.clone(),
                    name: (*name).to_string(),
                    rust_type: None,
                    syntax: None,
                    input_syntax: None,
                    enum_values: Vec::new(),
                    default: None,
                    effective: None,
                    apply: None,
                    restart_comparator: None,
                    absent_policy: None,
                    null_policy: None,
                    disclosure: None,
                    sensitivity: None,
                    protected: protected_set.contains(&path),
                    hidden,
                    doc: None,
                    presentation_description: None,
                    children: if hidden {
                        Vec::new()
                    } else {
                        build_member_children_plain(&path, *child_sel, protected_set)
                    },
                }
            })
            .collect(),
    }
}

/// Formats a `ReferenceDoc` as deterministic pretty-printed JSON with a trailing newline.
pub fn to_json_string(doc: &ReferenceDoc) -> Result<String, String> {
    let mut json = serde_json::to_string_pretty(doc).map_err(|e| format!("serialize JSON: {e}"))?;
    json.push('\n');
    Ok(json)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_unix_and_windows_host_paths() {
        let prefixes = vec![
            "/tmp/abc/home".to_string(),
            "/tmp/abc".to_string(),
            r"C:\Users\alice".to_string(),
        ];
        assert_eq!(
            normalize_host_paths("\"/tmp/abc/home/.rcode/shared/config.toml\"", &prefixes),
            "\"~/.rcode/shared/config.toml\""
        );
        assert_eq!(
            normalize_host_paths(r#""C:\Users\alice\.rcode\local""#, &prefixes),
            "\"~/.rcode/local\""
        );
    }
}
