//! TUI-only projections of shared status-provider values (`CLI-API-07`).

use crate::state::CliState;
use std::collections::BTreeMap;

/// Keeps the shared registry untouched while presenting focused, ID-free TUI labels.
pub(crate) fn project_tui_status(items: &mut BTreeMap<String, String>, state: &CliState) {
    if let Some(label) = items.get_mut("session") {
        match state.focused.as_ref() {
            Some(focused) if !label.is_empty() => {
                let title = state.sessions.iter()
                    .find(|meta| &meta.session_id == focused)
                    .and_then(|meta| meta.title.as_deref())
                    .filter(|title| {
                        !title.trim().is_empty() && !state.sessions.iter().any(|meta| {
                            !meta.session_id.0.is_empty() && title.contains(meta.session_id.0.as_str())
                        })
                    })
                    .unwrap_or("session");
                if label.as_str() != title {
                    label.clear();
                    label.push_str(title);
                }
            }
            _ => label.clear(),
        }
    }
    if let Some(status) = items.get_mut("turn_status") {
        if state.focused.is_none() || status.is_empty() {
            status.clear();
        } else if status.as_str() != "turn running" {
            status.clear();
            status.push_str("turn running");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{SessionId, SessionMeta};

    fn meta(id: &str, title: Option<&str>) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: title.map(str::to_string),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn focus_labels_are_safe_and_background_values_are_unchanged() {
        let id = SessionId::new("session-full-123");
        let mut state = CliState::default();
        state.sessions = vec![meta(&id.0, None)];
        state.focused = Some(id.clone());
        let shared = BTreeMap::from([
            ("session".to_string(), id.0.clone()),
            ("turn_status".to_string(), format!("turn running in {}", id.0)),
            ("background_busy".to_string(), "2 background session(s) busy".to_string()),
        ]);
        let mut display = shared.clone();
        project_tui_status(&mut display, &state);
        assert_eq!(display["session"], "session");
        assert_eq!(display["turn_status"], "turn running");
        assert_eq!(display["background_busy"], "2 background session(s) busy");
        assert_eq!(shared["session"], id.0);

        state.sessions[0].title = Some("friendly title".to_string());
        display = shared.clone();
        project_tui_status(&mut display, &state);
        assert_eq!(display["session"], "friendly title");
        state.sessions[0].title = Some(format!("title with {}", id.0));
        display = shared.clone();
        project_tui_status(&mut display, &state);
        assert_eq!(display["session"], "session");

        state.focused = None;
        display = shared;
        project_tui_status(&mut display, &state);
        assert_eq!(display["session"], "");
        assert_eq!(display["turn_status"], "");
        assert_eq!(display["background_busy"], "2 background session(s) busy");
    }
}
