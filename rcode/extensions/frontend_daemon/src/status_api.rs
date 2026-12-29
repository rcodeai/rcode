//! Narrow daemon projections for stored-session and status-bar RPCs.
//!
//! Spec: `DMN-API-03`, `PROTO-API-09`

use rcode_core::{CoreError, CoreResult, ConfigSnapshot, Scope, ScopeId};
use rcode_protocol::{
    project_status_value, project_turn_status_value, safe_status_title, scan_status_template,
    status_placeholder_key, status_template_from_raw, status_value_demand,
    turn_status_value_needs_metrics,
    LiveSessionStatus, SessionController, SessionId, SessionMeta, StatusDisplayInput,
    StatusTemplateError, StatusTemplateToken, StatusValueDemand, TurnCompletionStatus,
    TurnMetricsSummary,
    DEFAULT_BOTTOM_STATUS_TEMPLATE, DEFAULT_TOP_STATUS_TEMPLATE, DEFAULT_TURN_FOOTER_TEMPLATE,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const SESSION_CONTROLLER_UNAVAILABLE: &str = "session controller unavailable";
const STORED_SESSIONS_UNAVAILABLE: &str = "stored sessions unavailable";
const STATUS_TEMPLATE_UNAVAILABLE: &str = "status template unavailable";
const STATUS_TARGET_NOT_LIVE: &str = "status target is not live";
const LIVE_STATUS_UNAVAILABLE: &str = "live status unavailable";

const TURN_METRICS_UNAVAILABLE: &str = "turn metrics unavailable";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Bar {
    Top,
    Bottom,
}

impl Bar {
    pub(crate) fn updated_method(self) -> &'static str {
        match self {
            Self::Top => "status.top.updated",
            Self::Bottom => "status.bottom.updated",
        }
    }

    fn field(self) -> &'static str {
        match self {
            Self::Top => "top_status_bar",
            Self::Bottom => "status_bar",
        }
    }

    fn default_template(self) -> &'static [&'static str] {
        match self {
            Self::Top => DEFAULT_TOP_STATUS_TEMPLATE,
            Self::Bottom => DEFAULT_BOTTOM_STATUS_TEMPLATE,
        }
    }
}

pub(crate) async fn read(
    scope: &Scope,
    bar: Bar,
    session_id: &SessionId,
) -> CoreResult<Value> {
    let config = scope.config();
    let template = selected_template(&config, bar).map_err(|_| fixed_error(STATUS_TEMPLATE_UNAVAILABLE))?;
    let (selected_keys, demand) = selected_status_values(&template);

    let controller = scope
        .service::<dyn SessionController>()
        .ok_or_else(|| fixed_error(SESSION_CONTROLLER_UNAVAILABLE))?;
    let status = controller
        .read_live_session_status(session_id, demand.background_busy_count)
        .await
        .map_err(|_| fixed_error(LIVE_STATUS_UNAVAILABLE))?
        .ok_or_else(|| fixed_error(STATUS_TARGET_NOT_LIVE))?;

    let summary = if demand.turn_metrics_summary {
        controller
            .load_turn_metrics_summary(session_id)
            .await
            .ok()
            .flatten()
    } else {
        None
    };
    let active_sessions = if demand.live_session_count {
        controller.list_active_sessions().await.ok()
    } else {
        None
    };
    let context = if demand.context {
        if let Some(runtime) = scope.service::<dyn rcode_protocol::ContextRuntime>() {
            let agent_id = rcode_protocol::AgentId::new(format!("{}.agent-0", session_id.0));
            runtime.status(scope, session_id, &agent_id).await.ok()
        } else {
            None
        }
    } else {
        None
    };
    if demand.turn_metrics_summary || demand.live_session_count || demand.context {
        ensure_same_scope(&*controller, session_id, status.scope_id).await?;
    }
    let live_session_count = active_sessions.as_ref().map(|sessions| sessions.len());

    let input = display_input(
        session_id,
        &status,
        config.version(),
        summary.as_ref(),
        live_session_count,
        context.as_ref(),
        demand,
    );
    let mut values = BTreeMap::new();
    for key in selected_keys {
        let value = match active_sessions.as_ref() {
            Some(active_sessions) => project_status_value(
                &input,
                key,
                active_sessions
                    .iter()
                    .map(|session| &session.session_id)
                    .chain(std::iter::once(session_id)),
            ),
            None => project_status_value(&input, key, std::iter::once(session_id)),
        };
        if let Some(value) = value {
            values.insert(key.to_owned(), value.into_owned());
        }
    }

    Ok(json!({"template": template, "values": values}))
}

pub(crate) async fn turn_status_get(
    scope: &Scope,
    session_id: &SessionId,
    record_id: String,
    interval_index: Option<u32>,
) -> CoreResult<Value> {
    let config = scope.config();
    let template = selected_turn_template(&config)
        .map_err(|_| fixed_error(STATUS_TEMPLATE_UNAVAILABLE))?;
    let selected_keys = selected_placeholders(&template);

    let controller = scope
        .service::<dyn SessionController>()
        .ok_or_else(|| fixed_error(SESSION_CONTROLLER_UNAVAILABLE))?;
    let initial_status = controller
        .read_live_session_status(session_id, false)
        .await
        .map_err(|_| fixed_error(LIVE_STATUS_UNAVAILABLE))?
        .ok_or_else(|| fixed_error(STATUS_TARGET_NOT_LIVE))?;
    let initial_scope_id = initial_status.scope_id;

    let metrics_result = controller
        .load_turn_status(session_id, &record_id, interval_index)
        .await;
    ensure_same_scope(&*controller, session_id, initial_scope_id).await?;
    let view = metrics_result
        .map_err(|_| fixed_error(TURN_METRICS_UNAVAILABLE))?
        .ok_or_else(|| fixed_error(TURN_METRICS_UNAVAILABLE))?;
    // Spec: DMN-API-03 / PROTO-API-06. The controller projects one exact frozen interval;
    // unprojected rows, wrong execution identities, and modern response-ledger views that are
    // not one completed response never project as whole-execution totals.
    if view.record.record_id != record_id
        || !view.record.intervals.is_empty()
        || (view.record.response_ledger
            && (view.record.status != TurnCompletionStatus::Completed
                || view.record.totals.completed_responses != 1))
    {
        return Err(fixed_error(TURN_METRICS_UNAVAILABLE));
    }

    let mut values = BTreeMap::new();
    for key in selected_keys {
        if turn_status_value_needs_metrics(key) {
            if let Some(value) = project_turn_status_value(&view, key) {
                values.insert(key.to_owned(), value);
            }
        }
    }

    Ok(json!({"template": template, "values": values}))
}

pub(crate) async fn list_stored(scope: &Scope) -> CoreResult<Value> {
    let controller = scope
        .service::<dyn SessionController>()
        .ok_or_else(|| fixed_error(SESSION_CONTROLLER_UNAVAILABLE))?;
    let sessions = controller
        .list_stored_sessions()
        .await
        .map_err(|_| fixed_error(STORED_SESSIONS_UNAVAILABLE))?;
    let known_ids: Vec<&SessionId> = sessions
        .iter()
        .map(|session| &session.session_id)
        .collect();
    let result = sessions
        .iter()
        .map(|session| session_projection(session, known_ids.iter().copied()))
        .collect::<Vec<_>>();
    Ok(Value::Array(result))
}


pub(crate) fn project_attached_session(session: &SessionMeta) -> Value {
    session_projection(session, std::iter::once(&session.session_id))
}

pub(crate) async fn live_scope(
    scope: &Scope,
    session_id: &SessionId,
) -> CoreResult<Option<ScopeId>> {
    let controller = scope
        .service::<dyn SessionController>()
        .ok_or_else(|| fixed_error(SESSION_CONTROLLER_UNAVAILABLE))?;
    controller
        .read_live_session_status(session_id, false)
        .await
        .map(|status| status.map(|status| status.scope_id))
        .map_err(|_| fixed_error(LIVE_STATUS_UNAVAILABLE))
}

pub(crate) fn mentions_background_busy(scope: &Scope, bar: Bar) -> bool {
    let config = scope.config();
    let raw = match status_template_raw(&config, bar) {
        Ok(Some(Value::Array(items))) => items,
        Ok(None) => {
            return bar
                .default_template()
                .iter()
                .any(|item| template_mentions_background_busy(item));
        }
        Ok(Some(_)) | Err(_) => return false,
    };

    let mut found = false;
    for item in raw {
        let Some(template) = item.as_str() else {
            return false;
        };
        found |= template_mentions_background_busy(template);
    }
    found
}

fn selected_template(
    config: &ConfigSnapshot,
    bar: Bar,
) -> Result<Vec<String>, StatusTemplateError> {
    status_template_from_raw(status_template_raw(config, bar)?, bar.default_template())
}

fn selected_turn_template(
    config: &ConfigSnapshot,
) -> Result<Vec<String>, StatusTemplateError> {
    let raw = match config.raw_section("frontend") {
        None => None,
        Some(Value::Object(section)) => section.get("turn_footer"),
        Some(_) => return Err(StatusTemplateError::ExpectedStringArray),
    };
    status_template_from_raw(raw, DEFAULT_TURN_FOOTER_TEMPLATE)
}

fn status_template_raw<'a>(
    config: &'a ConfigSnapshot,
    bar: Bar,
) -> Result<Option<&'a Value>, StatusTemplateError> {
    match config.raw_section("frontend") {
        None => Ok(None),
        Some(Value::Object(section)) => Ok(section.get(bar.field())),
        Some(_) => Err(StatusTemplateError::ExpectedStringArray),
    }
}

fn selected_placeholders(template: &[String]) -> BTreeSet<&str> {
    let mut selected = BTreeSet::new();
    for item in template {
        for token in scan_status_template(item) {
            if let StatusTemplateToken::Placeholder(key) = token {
                selected.insert(status_placeholder_key(key));
            }
        }
    }
    selected
}

fn selected_status_values(
    template: &[String],
) -> (BTreeSet<&str>, StatusValueDemand) {
    let mut selected = selected_placeholders(template);
    let mut demand = StatusValueDemand::default();
    selected.retain(|key| {
        let Some(key_demand) = status_value_demand(key) else {
            return false;
        };
        demand = demand.union(key_demand);
        true
    });
    (selected, demand)
}

fn template_mentions_background_busy(template: &str) -> bool {
    scan_status_template(template).any(|token| {
        let StatusTemplateToken::Placeholder(key) = token else {
            return false;
        };
        status_value_demand(status_placeholder_key(key))
            .is_some_and(|demand| demand.background_busy_count)
    })
}

fn display_input<'a>(
    session_id: &'a SessionId,
    status: &'a LiveSessionStatus,
    config_version: u64,
    summary: Option<&'a TurnMetricsSummary>,
    live_session_count: Option<usize>,
    context: Option<&'a rcode_protocol::ContextStatus>,
    demand: StatusValueDemand,
) -> StatusDisplayInput<'a> {
    StatusDisplayInput {
        session_id: Some(session_id),
        title: if demand.session_metadata {
            status.title.as_deref()
        } else {
            None
        },
        role: if demand.session_metadata {
            status.role.as_deref()
        } else {
            None
        },
        created_at_ms: demand.session_metadata.then_some(status.created_at_ms),
        busy: demand.session_activity.then_some(status.busy),
        turn_active: demand.session_activity.then_some(status.turn_active),
        primary_model: if demand.primary_model {
            status.primary_model.as_ref()
        } else {
            None
        },
        config_version: demand.config_version.then_some(config_version),
        background_busy_count: if demand.background_busy_count {
            status.background_busy_count
        } else {
            None
        },
        summary: if demand.turn_metrics_summary {
            summary
        } else {
            None
        },
        live_session_count: if demand.live_session_count {
            live_session_count
        } else {
            None
        },
        context,
    }
}

fn session_projection<'a>(
    session: &'a SessionMeta,
    known_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Value {
    let title = match session.title.as_deref() {
        Some(title) => Some(
            safe_status_title(title, known_ids)
                .map(|title| title.into_owned())
                .unwrap_or_else(|| "session".to_owned()),
        ),
        None => None,
    };
    json!({"session_id": session.session_id, "title": title})
}

async fn ensure_same_scope(
    controller: &dyn SessionController,
    session_id: &SessionId,
    expected_scope_id: ScopeId,
) -> CoreResult<()> {
    let current = controller
        .read_live_session_status(session_id, false)
        .await
        .map_err(|_| fixed_error(LIVE_STATUS_UNAVAILABLE))?;
    match current {
        Some(status) if status.scope_id == expected_scope_id => Ok(()),
        Some(_) | None => Err(fixed_error(STATUS_TARGET_NOT_LIVE)),
    }
}

fn fixed_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "rcode-frontend-daemon".to_owned(),
        message: message.to_owned(),
    }
}
