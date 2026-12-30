//! Registered-only TUI status selection and projection helpers (`CLI-API-07`, `PROTO-API-09`).

use rcode_protocol::{
    safe_status_title, ContextStatus, LiveSessionStatus, SessionId, StatusBarRegistry,
    StatusDisplayInput, StatusPaths, StatusSelection, StatusValueDemand, StatusValueKind,
    TurnMetricsSummary,
};
use std::borrow::Cow;
use std::collections::BTreeMap;

/// Selected registered bar values and declaration kinds for one rendered view.
#[derive(Default)]
pub(crate) struct StatusProjection {
    pub(crate) values: BTreeMap<String, String>,
    pub(crate) kinds: BTreeMap<String, StatusValueKind>,
}

/// Selects registered declarations named by the supplied configured templates.
pub(crate) fn select_registered_status(
    registry: Option<&StatusBarRegistry>,
    templates: &[String],
) -> Option<StatusSelection> {
    registry.map(|registry| registry.select(templates.iter().map(String::as_str)))
}

/// Fieldwise demand union for the selected declarations, or an empty demand without a registry.
pub(crate) fn selected_status_demand(selection: Option<&StatusSelection>) -> StatusValueDemand {
    selection
        .map(StatusSelection::demand)
        .unwrap_or_default()
}

/// Safe focused title for the shared status input; never substitutes an identifier.
pub(crate) fn safe_status_title_value<'a>(
    title: Option<&'a str>,
    known_session_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Option<Cow<'a, str>> {
    safe_status_title(title?, known_session_ids)
}

/// Borrowed safe facts available for demand-gated status-input assembly.
pub(crate) struct StatusInputFacts<'a> {
    pub(crate) session_id: Option<&'a SessionId>,
    pub(crate) title: Option<&'a str>,
    pub(crate) live_status: Option<&'a LiveSessionStatus>,
    pub(crate) config_version: u64,
    pub(crate) summary: Option<&'a TurnMetricsSummary>,
    pub(crate) live_session_count: Option<usize>,
    pub(crate) context: Option<&'a ContextStatus>,
    pub(crate) paths: Option<&'a StatusPaths>,
    pub(crate) demand: StatusValueDemand,
}

/// Builds the shared input, clearing every category whose declaration demand is absent.
pub(crate) fn build_status_input<'a>(facts: StatusInputFacts<'a>) -> StatusDisplayInput<'a> {
    let demand = facts.demand;
    let live_status = facts.live_status;
    StatusDisplayInput {
        session_id: facts.session_id,
        title: if demand.session_metadata {
            facts.title
        } else {
            None
        },
        role: if demand.session_metadata {
            live_status.and_then(|status| status.role.as_deref())
        } else {
            None
        },
        created_at_ms: if demand.session_metadata {
            live_status.map(|status| status.created_at_ms)
        } else {
            None
        },
        busy: if demand.session_activity {
            live_status.map(|status| status.busy)
        } else {
            None
        },
        turn_active: if demand.session_activity {
            live_status.map(|status| status.turn_active)
        } else {
            None
        },
        primary_model: if demand.primary_model {
            live_status.and_then(|status| status.primary_model.as_ref())
        } else {
            None
        },
        config_version: demand.config_version.then_some(facts.config_version),
        background_busy_count: if demand.background_busy_count {
            live_status.and_then(|status| status.background_busy_count)
        } else {
            None
        },
        summary: if demand.turn_metrics_summary {
            facts.summary
        } else {
            None
        },
        live_session_count: if demand.live_session_count {
            facts.live_session_count
        } else {
            None
        },
        context: if demand.context { facts.context } else { None },
        paths: if demand.paths { facts.paths } else { None },
    }
}

/// Evaluates only selected registered providers and records their declaration kinds.
pub(crate) fn project_registered_status(
    selection: Option<&StatusSelection>,
    input: &StatusDisplayInput<'_>,
) -> StatusProjection {
    let Some(selection) = selection else {
        return StatusProjection::default();
    };
    let kinds = selection
        .declarations()
        .into_iter()
        .map(|declaration| (declaration.key.to_string(), declaration.kind))
        .collect();
    let values = selection.values(input);
    StatusProjection { values, kinds }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        StatusBarItemProvider, StatusVariableDeclaration, TurnMetricsSummary,
    };

    struct StubStatus {
        declaration: StatusVariableDeclaration,
    }

    impl StatusBarItemProvider for StubStatus {
        fn declaration(&self) -> StatusVariableDeclaration {
            self.declaration
        }

        fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
            match self.declaration.key {
                "alpha" => input.session_id.map(|_| "4".to_string()),
                "beta" => Some(input.title.unwrap_or("none").to_string()),
                _ => None,
            }
        }
    }

    fn declaration(
        key: &'static str,
        kind: StatusValueKind,
        demand: StatusValueDemand,
    ) -> StatusVariableDeclaration {
        StatusVariableDeclaration {
            key,
            description: "test status",
            kind,
            demand,
        }
    }

    #[test]
    fn projection_evaluates_only_selected_registered_keys_with_their_kinds() {
        let registry = StatusBarRegistry::new();
        registry
            .register(std::sync::Arc::new(StubStatus {
                declaration: declaration(
                    "alpha",
                    StatusValueKind::Count,
                    StatusValueDemand {
                        session_metadata: true,
                        ..StatusValueDemand::default()
                    },
                ),
            }))
            .expect("alpha registers");
        registry
            .register(std::sync::Arc::new(StubStatus {
                declaration: declaration(
                    "beta",
                    StatusValueKind::Text,
                    StatusValueDemand {
                        paths: true,
                        ..StatusValueDemand::default()
                    },
                ),
            }))
            .expect("beta registers");
        let templates = vec![
            "{alpha|grouped}".to_string(),
            "{unknown}".to_string(),
            "{bold}{beta}".to_string(),
        ];
        let selection = select_registered_status(Some(&registry), &templates)
            .expect("registry selects status");
        let demand = selected_status_demand(Some(&selection));
        assert!(demand.session_metadata);
        assert!(demand.paths);
        assert_eq!(
            selection
                .declarations()
                .into_iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );

        let session = SessionId::new("focused");
        let input = StatusDisplayInput {
            session_id: Some(&session),
            title: Some("safe title"),
            ..StatusDisplayInput::default()
        };
        let projection = project_registered_status(Some(&selection), &input);
        assert_eq!(
            projection.values.get("alpha").map(String::as_str),
            Some("4")
        );
        assert_eq!(
            projection.values.get("beta").map(String::as_str),
            Some("safe title")
        );
        assert!(!projection.values.contains_key("unknown"));
        assert_eq!(projection.kinds.get("alpha"), Some(&StatusValueKind::Count));
        assert_eq!(projection.kinds.get("beta"), Some(&StatusValueKind::Text));
        assert_eq!(projection.kinds.len(), 2);

        let empty = project_registered_status(None, &input);
        assert!(empty.values.is_empty());
        assert!(empty.kinds.is_empty());
    }

    #[test]
    fn input_assembly_gates_every_fact_category_by_demand() {
        let session = SessionId::new("focused");
        let scope_id = rcode_core::Scope::new_root(rcode_core::ConfigDocument::new()).id();
        let live_status = LiveSessionStatus {
            scope_id,
            title: Some("safe title".to_string()),
            role: Some("reviewer".to_string()),
            created_at_ms: 12,
            busy: true,
            turn_active: false,
            primary_model: None,
            background_busy_count: Some(2),
        };
        let summary = TurnMetricsSummary::default();
        let context = ContextStatus::default();
        let paths = StatusPaths {
            scope_id,
            directory: None,
            workspace_root: None,
            base_directory: None,
        };
        let input = build_status_input(StatusInputFacts {
            session_id: Some(&session),
            title: Some("safe title"),
            live_status: Some(&live_status),
            config_version: 7,
            summary: Some(&summary),
            live_session_count: Some(3),
            context: Some(&context),
            paths: Some(&paths),
            demand: StatusValueDemand::default(),
        });
        assert_eq!(input.session_id, Some(&session));
        assert_eq!(input.title, None);
        assert_eq!(input.role, None);
        assert_eq!(input.created_at_ms, None);
        assert_eq!(input.busy, None);
        assert_eq!(input.turn_active, None);
        assert_eq!(input.config_version, None);
        assert_eq!(input.background_busy_count, None);
        assert!(input.summary.is_none());
        assert_eq!(input.live_session_count, None);
        assert!(input.context.is_none());
        assert!(input.paths.is_none());

        let demand = StatusValueDemand {
            session_metadata: true,
            session_activity: true,
            background_busy_count: true,
            primary_model: true,
            config_version: true,
            live_session_count: true,
            turn_metrics_summary: true,
            context: true,
            paths: true,
        };
        let input = build_status_input(StatusInputFacts {
            session_id: Some(&session),
            title: Some("safe title"),
            live_status: Some(&live_status),
            config_version: 7,
            summary: Some(&summary),
            live_session_count: Some(3),
            context: Some(&context),
            paths: Some(&paths),
            demand,
        });
        assert_eq!(input.title, Some("safe title"));
        assert_eq!(input.role, Some("reviewer"));
        assert_eq!(input.created_at_ms, Some(12));
        assert_eq!(input.busy, Some(true));
        assert_eq!(input.turn_active, Some(false));
        assert_eq!(input.config_version, Some(7));
        assert_eq!(input.background_busy_count, Some(2));
        assert!(input.summary.is_some());
        assert_eq!(input.live_session_count, Some(3));
        assert!(input.context.is_some());
        assert!(input.paths.is_some());
    }

    #[test]
    fn safe_title_rejects_known_ids_and_sanitizes_controls() {
        let id = SessionId::new("session-full-123");
        assert_eq!(safe_status_title_value(None, [&id]), None);
        assert_eq!(safe_status_title_value(Some("   "), [&id]), None);
        assert_eq!(
            safe_status_title_value(Some("title session-full-123"), [&id]),
            None
        );
        assert_eq!(
            safe_status_title_value(Some("A\nB\tC"), [&id]).as_deref(),
            Some("A B C")
        );
    }
}
