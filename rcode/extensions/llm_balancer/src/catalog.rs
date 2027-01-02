//! Pure catalog projection for virtual provider groups.

use std::collections::{BTreeMap, BTreeSet};

use rcode_protocol::{ModelCatalogSnapshot, ModelCatalogStatus, ProviderModelCatalog, ProviderModelInfo};

use crate::config::{self, Group};

/// Projects from an already captured physical snapshot; catalog rows never restrict routing.
pub(crate) fn project(
    group_id: &str,
    group: &Group,
    members: &[String],
    physical: &ModelCatalogSnapshot,
) -> ProviderModelCatalog {
    let members: BTreeSet<&str> = members.iter().map(String::as_str)
        .filter(|id| config::contains(group, id)).collect();
    let catalogs: BTreeMap<&str, &ProviderModelCatalog> = physical.providers.iter()
        .filter(|row| members.contains(row.provider_id.as_str()))
        .map(|row| (row.provider_id.as_str(), row)).collect();
    let mut names: BTreeSet<String> = group.models.keys().cloned().collect();
    for catalog in catalogs.values() {
        for model in &catalog.models {
            if !group.models.contains_key(&model.id) { names.insert(model.id.clone()); }
        }
    }

    let mut models = Vec::new();
    for name in names {
        let mut targets = Vec::new();
        for member in &members {
            // Conflicting mappings are rejected by configuration validation.
            if let Ok(Some(target)) = config::model(group, &name, member) {
                targets.push(catalogs.get(member).and_then(|catalog| catalog.models.iter().find(|row| row.id == target)));
            }
        }
        if targets.is_empty() { continue; }
        let mut projected = ProviderModelInfo {
            id: name, display_name: None, context_window: group.context_window, max_output_tokens: None,
            thinking_levels: None, vision: None, tool_calling: None,
        };
        if let Some(rows) = targets.into_iter().collect::<Option<Vec<_>>>() {
            let first = rows[0];
            if group.context_window.is_none() {
                projected.context_window = first.context_window.filter(|value| *value > 0).and_then(|value| rows.iter().try_fold(value, |min, row| row.context_window.filter(|n| *n > 0).map(|n| min.min(n))));
            }
            projected.max_output_tokens = first.max_output_tokens.and_then(|value| rows.iter().try_fold(value, |min, row| row.max_output_tokens.map(|n| min.min(n))));
            projected.vision = common_bool(&rows, |row| row.vision);
            projected.tool_calling = common_bool(&rows, |row| row.tool_calling);
            if rows.iter().all(|row| row.thinking_levels.is_some()) {
                let mut levels = first.thinking_levels.clone().unwrap_or_default();
                levels.retain(|level| rows.iter().all(|row| row.thinking_levels.as_ref().is_some_and(|other| other.contains(level))));
                levels.dedup();
                projected.thinking_levels = Some(levels);
            }
        }
        models.push(projected);
    }
    let complete = catalogs.len() == members.len();
    let status = if members.is_empty() { ModelCatalogStatus::Available }
        else if !complete || catalogs.values().any(|row| row.status == ModelCatalogStatus::Loading) { ModelCatalogStatus::Loading }
        else if catalogs.values().any(|row| row.status == ModelCatalogStatus::Stale) { ModelCatalogStatus::Stale }
        else if catalogs.values().any(|row| row.status == ModelCatalogStatus::Failed) { ModelCatalogStatus::Failed }
        else if catalogs.values().all(|row| row.status == ModelCatalogStatus::Unsupported) { ModelCatalogStatus::Unsupported }
        else if catalogs.values().all(|row| row.status == ModelCatalogStatus::ManualOnly) { ModelCatalogStatus::ManualOnly }
        else { ModelCatalogStatus::Available };
    let generation = if complete && !members.is_empty() { catalogs.values().try_fold(u64::MAX, |min, row| row.generation.map(|n| min.min(n))) } else { None };
    let refreshed_at_ms = if complete && !members.is_empty() { catalogs.values().try_fold(u64::MAX, |min, row| row.refreshed_at_ms.map(|n| min.min(n))) } else { None };
    ProviderModelCatalog { provider_id: group_id.to_owned(), status, generation, models, refreshed_at_ms }
}

/// Computes route metadata even when the logical name has no catalog row (BAL-API-02).
pub(crate) fn route_window(
    group: &Group,
    members: &[String],
    physical: &ModelCatalogSnapshot,
    name: &str,
) -> Option<u64> {
    if let Some(window) = group.context_window { return Some(window); }
    let mut minimum = None;
    for member in members.iter().filter(|id| config::contains(group, id)) {
        let Some(target) = config::model(group, name, member).ok()? else { continue; };
        let window = physical.providers.iter().find(|catalog| catalog.provider_id == *member)?
            .models.iter().find(|row| row.id == target)?.context_window.filter(|value| *value > 0)?;
        minimum = Some(minimum.map_or(window, |value: u64| value.min(window)));
    }
    minimum
}

fn common_bool(rows: &[&ProviderModelInfo], get: impl Fn(&ProviderModelInfo) -> Option<bool>) -> Option<bool> {
    rows.iter().try_fold(true, |all, row| get(row).map(|value| all && value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Failover;

    fn row(id: &str, context: u64, vision: bool) -> ProviderModelInfo {
        ProviderModelInfo { id: id.into(), display_name: Some("display".into()), context_window: Some(context),
            max_output_tokens: Some(context / 2), thinking_levels: None, vision: Some(vision), tool_calling: Some(true) }
    }
    fn catalog(id: &str, models: Vec<ProviderModelInfo>) -> ProviderModelCatalog {
        ProviderModelCatalog { provider_id: id.into(), status: ModelCatalogStatus::Available,
            generation: Some(1), models, refreshed_at_ms: Some(5) }
    }
    fn group() -> Group {
        Group { members: vec!["*".into()], exclude: vec![], strategy: "least_sessions".into(), preference: None,
            models: BTreeMap::from([("alias".into(), BTreeMap::from([("a".into(), "x".into()), ("b".into(), "y".into())]))]),
            context_window: None, failover: Failover::default() }
    }
    #[test]
    fn aliases_shadow_and_capabilities_are_common() {
        let snapshot = ModelCatalogSnapshot { providers: vec![
            catalog("a", vec![row("x", 100, true), row("alias", 999, true), row("shared", 60, true)]),
            catalog("b", vec![row("y", 80, false), row("shared", 40, true)])] };
        let result = project("group", &group(), &["a".into(), "b".into(), "a".into()], &snapshot);
        let alias = result.models.iter().find(|row| row.id == "alias").unwrap();
        assert_eq!(alias.context_window, Some(80));
        assert_eq!(alias.vision, Some(false));
        assert_eq!(result.models.iter().filter(|row| row.id == "alias").count(), 1);
        assert_eq!(result.models.iter().find(|row| row.id == "shared").unwrap().context_window, Some(40));
        assert_eq!(result.models.iter().find(|row| row.id == "x").unwrap().context_window, None);
    }
    #[test]
    fn missing_target_is_unknown_and_unmapped_alias_is_not_listed() {
        let mut group = group();
        group.models.insert("unmapped".into(), BTreeMap::from([("z".into(), "z".into())]));
        let snapshot = ModelCatalogSnapshot { providers: vec![catalog("a", vec![row("x", 100, true)])] };
        let result = project("group", &group, &["a".into(), "b".into()], &snapshot);
        assert_eq!(result.status, ModelCatalogStatus::Loading);
        assert_eq!(result.models.iter().find(|row| row.id == "alias").unwrap().vision, None);
        assert!(!result.models.iter().any(|row| row.id == "unmapped"));
    }
    // Spec: BAL-API-02, BAL-ACC-06
    #[test]
    fn explicit_window_overrides_known_and_unknown_members() {
        let mut group = group();
        group.context_window = Some(200);
        let snapshot = ModelCatalogSnapshot { providers: vec![catalog("a", vec![row("x", 100, true), row("shared", 60, true)])] };
        let result = project("group", &group, &["a".into(), "b".into()], &snapshot);
        assert_eq!(result.models.iter().find(|row| row.id == "alias").unwrap().context_window, Some(200));
        assert_eq!(result.models.iter().find(|row| row.id == "shared").unwrap().context_window, Some(200));
        group.context_window = None;
        let result = project("group", &group, &["a".into(), "b".into()], &snapshot);
        assert_eq!(result.models.iter().find(|row| row.id == "alias").unwrap().context_window, None);
    }

    // Spec: BAL-API-02, BAL-ACC-07
    #[test]
    fn route_window_covers_unlisted_models_and_all_members() {
        let mut group = group();
        let members = vec!["a".into(), "b".into()];
        let snapshot = ModelCatalogSnapshot { providers: vec![
            catalog("a", vec![row("x", 100, true), row("shared", 60, true)]),
            catalog("b", vec![row("y", 80, true), row("shared", 40, true)]),
        ] };
        assert_eq!(route_window(&group, &members, &snapshot, "alias"), Some(80));
        assert_eq!(route_window(&group, &members, &snapshot, "shared"), Some(40));
        assert_eq!(route_window(&group, &members, &snapshot, "x"), None);
        assert_eq!(route_window(&group, &members, &snapshot, "unlisted"), None);
        group.context_window = Some(200);
        assert_eq!(route_window(&group, &members, &snapshot, "unlisted"), Some(200));
    }
}
