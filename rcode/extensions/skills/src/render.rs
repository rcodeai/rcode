//! Private deterministic index JSON rendering for skills (`SKL-API-04`, `SKL-INV-05`,
//! `SKL-INV-08`). No public rendering helper is exposed by the contracts.

use rcode_skills_contract::{
    SkillCatalogSnapshot, SkillId, SkillMetadata, SkillOmissionReason, SkillSourceId,
    SkillSourceKind, SkillVisibility,
};
use std::fmt::Write as _;

fn push_json_string(output: &mut String, value: &str) {
    output.push('"');
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{8}' => output.push_str("\\b"),
            '\u{c}' => output.push_str("\\f"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            character if (character as u32) < 0x20 => {
                let _ = write!(output, "\\u{:04x}", character as u32);
            }
            character => output.push(character),
        }
    }
    output.push('"');
}

fn push_json_bool(output: &mut String, value: bool) {
    output.push_str(if value { "true" } else { "false" });
}

fn push_string_array(output: &mut String, values: &[String]) {
    output.push('[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        push_json_string(output, value);
    }
    output.push(']');
}

fn push_metadata_map(output: &mut String, metadata: &std::collections::BTreeMap<String, String>) {
    output.push('{');
    for (index, (key, value)) in metadata.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        push_json_string(output, key);
        output.push(':');
        push_json_string(output, value);
    }
    output.push('}');
}

fn push_index_item(output: &mut String, metadata: &SkillMetadata) {
    output.push_str("{\"id\":");
    push_json_string(output, metadata.id.as_str());
    output.push_str(",\"source_id\":");
    push_json_string(output, metadata.source.source_id.as_str());
    output.push_str(",\"version\":");
    push_json_string(output, metadata.version.as_str());
    output.push_str(",\"name\":");
    push_json_string(output, &metadata.name);
    output.push_str(",\"description\":");
    push_json_string(output, &metadata.description);
    output.push_str(",\"tags\":");
    push_string_array(output, &metadata.tags);
    if let Some(when_to_use) = &metadata.when_to_use {
        output.push_str(",\"when_to_use\":");
        push_json_string(output, when_to_use);
    }
    if let Some(allowed_tools) = &metadata.allowed_tools {
        output.push_str(",\"allowed_tools\":");
        push_string_array(output, allowed_tools);
    }
    output.push_str(",\"metadata\":");
    push_metadata_map(output, &metadata.metadata);
    output.push_str(",\"has_resources\":");
    push_json_bool(output, metadata.has_resources);
    output.push('}');
}

fn push_omission(
    output: &mut String,
    id: Option<&SkillId>,
    source_id: Option<&SkillSourceId>,
    reason: &SkillOmissionReason,
) {
    output.push('{');
    let mut first = true;
    if let Some(id) = id {
        output.push_str("\"id\":");
        push_json_string(output, id.as_str());
        first = false;
    }
    if let Some(source_id) = source_id {
        if !first {
            output.push(',');
        }
        output.push_str("\"source_id\":");
        push_json_string(output, source_id.as_str());
        first = false;
    }
    if !first {
        output.push(',');
    }
    output.push_str("\"reason\":");
    push_json_string(output, reason.as_str());
    output.push('}');
}

/// Renders the exact canonical compact `{items, omitted}` JSON object (`SKC-API-02`).
pub(crate) fn render_index(snapshot: &SkillCatalogSnapshot) -> String {
    let mut output = String::from("{\"items\":[");
    for (index, metadata) in snapshot.entries.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        push_index_item(&mut output, metadata);
    }
    output.push_str("],\"omitted\":[");
    for (index, omitted) in snapshot.omitted.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        push_omission(
            &mut output,
            omitted.id.as_ref(),
            omitted.source_id.as_ref(),
            &omitted.reason,
        );
    }
    output.push_str("]}");
    output
}

/// Renders the deterministic metadata JSON object served at `skills/<id>/meta.json`.
pub(crate) fn render_metadata(metadata: &SkillMetadata) -> String {
    let mut output = String::from("{\"id\":");
    push_json_string(&mut output, metadata.id.as_str());
    output.push_str(",\"source_id\":");
    push_json_string(&mut output, metadata.source.source_id.as_str());
    output.push_str(",\"source_kind\":");
    push_json_string(
        &mut output,
        match &metadata.source.kind {
            SkillSourceKind::Inline => "inline",
            SkillSourceKind::Extension => "extension",
        },
    );
    output.push_str(",\"trusted_origin\":");
    push_json_bool(&mut output, metadata.source.trusted_origin);
    if let Some(label) = &metadata.source.origin_label {
        output.push_str(",\"origin_label\":");
        push_json_string(&mut output, label);
    }
    output.push_str(",\"version\":");
    push_json_string(&mut output, metadata.version.as_str());
    output.push_str(",\"name\":");
    push_json_string(&mut output, &metadata.name);
    output.push_str(",\"description\":");
    push_json_string(&mut output, &metadata.description);
    output.push_str(",\"tags\":");
    push_string_array(&mut output, &metadata.tags);
    if let Some(when_to_use) = &metadata.when_to_use {
        output.push_str(",\"when_to_use\":");
        push_json_string(&mut output, when_to_use);
    }
    if let Some(allowed_tools) = &metadata.allowed_tools {
        output.push_str(",\"allowed_tools\":");
        push_string_array(&mut output, allowed_tools);
    }
    output.push_str(",\"metadata\":");
    push_metadata_map(&mut output, &metadata.metadata);
    output.push_str(",\"has_resources\":");
    push_json_bool(&mut output, metadata.has_resources);
    output.push_str(",\"enabled\":");
    push_json_bool(&mut output, metadata.enabled);
    output.push_str(",\"visibility\":");
        push_json_string(
            &mut output,
            match &metadata.visibility {
                SkillVisibility::Listed => "listed",
                SkillVisibility::Hidden => "hidden",
            },
        );
    output.push('}');
    output
}

#[cfg(test)]
mod w07_tests {
    use super::*;
    use rcode_skills_contract::{SkillSourceRef, SkillVersion};
    use std::path::PathBuf;

    #[test]
    fn w07_workspace_binding_never_leaks_host_path_in_json() {
        let cwd = PathBuf::from("/canonical/private-workspace-path");
        let metadata = SkillMetadata {
            id: SkillId::new("ws-demo").expect("valid id"),
            source: SkillSourceRef {
                source_id: SkillSourceId::new("ws-src-demo").expect("valid source id"),
                kind: SkillSourceKind::Inline,
                trusted_origin: true,
                origin_label: None,
                workspace: Some(cwd.clone()),
            },
            version: SkillVersion::new("v1").expect("valid version"),
            name: "Demo".to_string(),
            description: "Description".to_string(),
            tags: vec!["tag".to_string()],
            when_to_use: None,
            allowed_tools: None,
            metadata: Default::default(),
            has_resources: true,
            enabled: true,
            visibility: SkillVisibility::Listed,
        };
        let meta_json = render_metadata(&metadata);
        assert!(!meta_json.contains("private-workspace-path"));
        assert!(!meta_json.contains("workspace"));
        let index_json = render_index(&SkillCatalogSnapshot {
            generation: 7,
            configured_char_budget: 4096,
            entries: vec![metadata],
            omitted: Vec::new(),
        });
        assert!(!index_json.contains("private-workspace-path"));
        assert!(index_json.contains("\"id\":\"ws-demo\""));
    }
}

