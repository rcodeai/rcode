//! Private deterministic JSON and prompt rendering for skills (`SKL-API-04`, `SKL-API-05`,
//! `SKL-INV-05`, `SKL-INV-08`). No public rendering helper is exposed by the contracts.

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

const USAGE_INSTRUCTIONS: &str = "Skills are available lazily through read-only skill:// virtual files. Read skill://index for the catalog; read skill://skills/<id>/meta.json for metadata, skill://skills/<id>/SKILL.md for the full skill body, and skill://skills/<id>/files/<rel> for declared auxiliary resources. Discovery and reads never activate a skill and grant no tools.";

fn push_prompt_text(output: &mut String, value: &str) {
    for character in value.chars() {
        match character {
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            character if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') => {
                let _ = write!(output, "\\u{{{:x}}}", character as u32);
            }
            character => output.push(character),
        }
    }
}

#[derive(Clone)]
struct OmissionEntry {
    id: Option<SkillId>,
    source_id: Option<SkillSourceId>,
    reason: String,
}

fn omission_key(entry: &OmissionEntry) -> (String, Option<SkillId>, Option<SkillSourceId>) {
    (
        entry.reason.clone(),
        entry.id.clone(),
        entry.source_id.clone(),
    )
}

fn push_usage_item(output: &mut String, metadata: &SkillMetadata) {
    output.push_str("- ");
    output.push_str(metadata.id.as_str());
    output.push_str(" (");
    output.push_str(metadata.source.source_id.as_str());
    output.push_str("): ");
    push_prompt_text(output, &metadata.name);
    output.push_str(" - ");
    push_prompt_text(output, &metadata.description);
    if let Some(when_to_use) = &metadata.when_to_use {
        output.push_str(" [when_to_use: ");
        push_prompt_text(output, when_to_use);
        output.push(']');
    }
    if metadata.has_resources {
        output.push_str(" [resources: skill://skills/");
        output.push_str(metadata.id.as_str());
        output.push_str("/files/<rel>]");
    }
}

fn build_usage_prompt(snapshot: &SkillCatalogSnapshot, keep: usize, aggregate: bool) -> String {
    let mut output = String::new();
    output.push_str(USAGE_INSTRUCTIONS);
    output.push_str("\nAvailable skills:\n");
    for (index, metadata) in snapshot.entries.iter().take(keep).enumerate() {
        if index > 0 {
            output.push('\n');
        }
        push_usage_item(&mut output, metadata);
    }
    let mut omissions: Vec<OmissionEntry> = snapshot
        .omitted
        .iter()
        .map(|omitted| OmissionEntry {
            id: omitted.id.clone(),
            source_id: omitted.source_id.clone(),
            reason: omitted.reason.as_str().to_owned(),
        })
        .collect();
    for metadata in snapshot.entries.iter().skip(keep) {
        omissions.push(OmissionEntry {
            id: Some(metadata.id.clone()),
            source_id: Some(metadata.source.source_id.clone()),
            reason: SkillOmissionReason::BudgetExceeded.as_str().to_owned(),
        });
    }
    omissions.sort_by_key(omission_key);
    if !omissions.is_empty() {
        output.push_str("\nOmitted: ");
        if aggregate {
            let mut counts: std::collections::BTreeMap<&str, usize> =
                std::collections::BTreeMap::new();
            for omission in &omissions {
                *counts.entry(omission.reason.as_str()).or_insert(0) += 1;
            }
            for (index, (reason, count)) in counts.iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                let _ = write!(output, "{count} {reason}");
            }
            output.push_str(" (increase skills.max_description_chars to include more)");
        } else {
            for (index, omission) in omissions.iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                match (&omission.id, &omission.source_id) {
                    (Some(id), Some(source_id)) => {
                        output.push_str(id.as_str());
                        output.push('@');
                        output.push_str(source_id.as_str());
                    }
                    (Some(id), None) => output.push_str(id.as_str()),
                    (None, Some(source_id)) => {
                        output.push('@');
                        output.push_str(source_id.as_str());
                    }
                    (None, None) => {}
                }
                output.push_str(" (");
                output.push_str(&omission.reason);
                output.push(')');
            }
        }
    }
    output
}

// SKL-API-05: cost each candidate without repeatedly rendering the catalog.
fn usage_keep(snapshot: &SkillCatalogSnapshot, budget: usize, aggregate: bool) -> Option<usize> {
    let mut scratch = String::new();
    let mut item_costs = Vec::with_capacity(snapshot.entries.len());
    let mut items_len = 0usize;
    for item in &snapshot.entries {
        scratch.clear();
        push_usage_item(&mut scratch, item);
        let cost = scratch.chars().count();
        items_len += cost;
        item_costs.push(cost);
    }
    let mut detailed_len = 0usize;
    let mut counts = std::collections::BTreeMap::<&str, usize>::new();
    for omission in &snapshot.omitted {
        let reason = omission.reason.as_str();
        let id_len = omission.id.as_ref().map_or(0, |id| id.as_str().len());
        let source_len = omission.source_id.as_ref().map_or(0, |id| id.as_str().len());
        detailed_len += id_len + source_len + usize::from(omission.source_id.is_some()) + 3 + reason.len();
        *counts.entry(reason).or_default() += 1;
    }
    let mut omitted_count = snapshot.omitted.len();
    let frame_len = USAGE_INSTRUCTIONS.chars().count() + "\nAvailable skills:\n".len();
    for keep in (0..=snapshot.entries.len()).rev() {
        let omission_len = if omitted_count == 0 {
            0
        } else if aggregate {
            let reasons_len: usize = counts.iter().map(|(reason, count)| {
                count.ilog10() as usize + 2 + reason.len()
            }).sum();
            "\nOmitted: ".len() + reasons_len + counts.len().saturating_sub(1) * 2
                + " (increase skills.max_description_chars to include more)".len()
        } else {
            "\nOmitted: ".len() + detailed_len + omitted_count.saturating_sub(1) * 2
        };
        if frame_len + items_len + keep.saturating_sub(1) + omission_len <= budget {
            return Some(keep);
        }
        if keep > 0 {
            let item = &snapshot.entries[keep - 1];
            items_len -= item_costs[keep - 1];
            let reason = SkillOmissionReason::BudgetExceeded.as_str();
            detailed_len += item.id.as_str().len() + 1 + item.source.source_id.as_str().len() + 3 + reason.len();
            *counts.entry(reason).or_default() += 1;
            omitted_count += 1;
        }
    }
    None
}

/// Renders the bounded `SkillUsage` prompt, or `None` when no visible skill exists or the
/// fixed frame cannot fit the configured rendered-character budget (`SKL-API-05`, `SKL-INV-08`).
pub(crate) fn render_skill_usage(snapshot: &SkillCatalogSnapshot) -> Option<String> {
    if snapshot.entries.is_empty() && snapshot.omitted.is_empty() {
        return None;
    }
    let budget = snapshot.configured_char_budget;
    for aggregate in [false, true] {
        if let Some(keep) = usage_keep(snapshot, budget, aggregate) {
            return Some(build_usage_prompt(snapshot, keep, aggregate));
        }
    }
    None
}
