use crate::completion::display_path;
use rcode_config_contract::{
    BindingRegistry, ConfigEditor, Disclosure, EditorError, EditorStatus, Inspection,
    PresentationBatch, PresentationEvidence, PresentationInput, PresentationRequest,
    PresentationRow, PresentationView, SaveWarning, SourceFlags,
};
use rcode_core::Scope;
use rcode_protocol::Presentation;
use std::fmt::{self, Write as _};
use std::sync::Arc;

const CONFIG_UNAVAILABLE: &str = "Configuration editor is unavailable.";
const NO_SAFE_SETTINGS: &str = "No safely presentable settings.";
const NO_SAFE_SETTING: &str = "No safe setting is registered for that path.";
const PRESENTATION_UNAVAILABLE: &str = "Configuration presentation is unavailable.";
const INVALID_CONFIRMATION: &str = "Save confirmation is no longer valid.";
const CONFIG_USAGE: &str =
    "Usage: /config [show [path] | status | set <path> <value> | unset <path> | save [confirm]]";

#[derive(Clone, Copy)]
enum Role {
    Heading,
    Path,
    Label,
    Value,
    Notice,
    Warning,
    Error,
}

pub(super) struct Rendered {
    pub(super) presentation: Presentation,
    pub(super) is_error: bool,
}

impl Rendered {
    fn message(text: &str, role: Role, is_error: bool) -> Self {
        let mut presentation = Presentation::message(String::new());
        push_role(&mut presentation, text, role);
        Self {
            presentation,
            is_error,
        }
    }

    fn popup() -> Self {
        Self {
            presentation: Presentation::popup(String::new()),
            is_error: false,
        }
    }
}

pub(super) fn usage() -> Rendered {
    Rendered::message(CONFIG_USAGE, Role::Notice, false)
}

pub(super) fn unavailable() -> Rendered {
    Rendered::message(CONFIG_UNAVAILABLE, Role::Error, true)
}

pub(super) fn no_pending_confirmation() -> Rendered {
    Rendered::message("No save confirmation is pending.", Role::Notice, false)
}

pub(super) fn invalid_confirmation() -> Rendered {
    Rendered::message(INVALID_CONFIRMATION, Role::Error, true)
}

pub(super) fn change_submitted() -> Rendered {
    Rendered::message("Configuration change submitted.", Role::Notice, false)
}

pub(super) fn no_entries() -> Rendered {
    Rendered::message("No configuration entries to save.", Role::Notice, false)
}

pub(super) fn saved(entry_count: usize, saved_but_masked: usize) -> Rendered {
    let mut rendered = Rendered {
        presentation: Presentation::message(String::new()),
        is_error: false,
    };
    rendered.presentation.template.push_str(role_prefix(Role::Notice));
    push_static(&mut rendered.presentation, "Saved ");
    push_display(&mut rendered.presentation, entry_count);
    push_static(&mut rendered.presentation, " entries; ");
    push_display(&mut rendered.presentation, saved_but_masked);
    push_static(
        &mut rendered.presentation,
        " remain in the live overlay.{reset}",
    );
    rendered
}

pub(super) fn editor_error(error: &EditorError) -> Rendered {
    let message = match error {
        EditorError::InvalidPath => "Invalid configuration path.",
        EditorError::InvalidInput => "Configuration value was rejected.",
        EditorError::ValidationRejected => "Configuration change was rejected.",
        EditorError::SourceUnavailable => "Configuration source is unavailable.",
        EditorError::Conflict => "Configuration source changed; save was not written.",
        EditorError::InvalidConfirmation => INVALID_CONFIRMATION,
        EditorError::SaveFailed => "Configuration save failed.",
        EditorError::Cancelled => "Configuration operation cancelled.",
        EditorError::TerminalObserverPanic { .. } => "Configuration operation failed.",
    };
    Rendered::message(message, Role::Error, true)
}

pub(super) async fn show(scope: &Scope, path: Option<&str>) -> Rendered {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.inspect(path.map(str::to_owned)).await {
            Ok(inspection) => render_inspection(&inspection, path.is_some()),
            Err(error) => editor_error(&error),
        };
    }
    show_owner_defaults(scope, path).await
}

pub(super) async fn status(scope: &Scope) -> Rendered {
    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
        return unavailable();
    };
    match editor.status().await {
        Ok(status) => render_status(&status),
        Err(error) => editor_error(&error),
    }
}

pub(super) fn save_confirmation(warnings: &[SaveWarning]) -> Rendered {
    let mut rendered = Rendered::popup();
    push_role(
        &mut rendered.presentation,
        "Save confirmation required:",
        Role::Heading,
    );
    for warning in warnings {
        push_static(&mut rendered.presentation, "\n");
        let message = match warning {
            SaveWarning::PlaintextCredential => "Credentials will be saved as plaintext.",
            SaveWarning::PlaintextSensitiveValue => {
                "Sensitive values will be saved as plaintext."
            }
            SaveWarning::UnknownSetting => "Unknown settings will be saved as plaintext.",
            SaveWarning::MaskedEntry => "Some settings are masked by higher-priority sources.",
            SaveWarning::TargetMetadataChanged => "The target file metadata changed.",
            SaveWarning::ReplacedValueFormattingLoss => {
                "Replacing values may lose existing formatting."
            }
        };
        push_role(
            &mut rendered.presentation,
            &format!("- {message}"),
            Role::Warning,
        );
    }
    push_static(&mut rendered.presentation, "\n");
    push_role(
        &mut rendered.presentation,
        "Run /config save confirm to continue.",
        Role::Notice,
    );
    rendered
}

fn render_inspection(inspection: &Inspection, path_supplied: bool) -> Rendered {
    render_rows(&inspection.rows, true, path_supplied)
}

fn render_rows(
    rows: &[PresentationRow],
    include_effective: bool,
    path_supplied: bool,
) -> Rendered {
    if rows.is_empty() {
        return no_safe_output(path_supplied);
    }

    let mut rendered = Rendered::popup();
    push_role(
        &mut rendered.presentation,
        "Safe configuration settings:",
        Role::Heading,
    );
    for row in rows {
        push_static(&mut rendered.presentation, "\n");
        let path = display_path(row.key.path().segments().iter().copied());
        push_role(&mut rendered.presentation, &path, Role::Path);
        if let Disclosure::Known(default) = &row.default {
            push_row_field_label(&mut rendered.presentation, "default:");
            match default {
                Some(value) => push_role(
                    &mut rendered.presentation,
                    value.as_str(),
                    Role::Value,
                ),
                None => push_role(&mut rendered.presentation, "none", Role::Value),
            }
        }
        if include_effective {
            if let Disclosure::Known(value) = &row.effective {
                push_row_field_label(&mut rendered.presentation, "effective:");
                push_role(
                    &mut rendered.presentation,
                    value.as_str(),
                    Role::Value,
                );
            }
            if let Disclosure::Known(apply) = row.apply {
                push_row_field_label(&mut rendered.presentation, "apply:");
                push_role(
                    &mut rendered.presentation,
                    apply_label(apply),
                    Role::Value,
                );
            }
            if let Disclosure::Known(pending) = row.pending {
                push_row_field_label(&mut rendered.presentation, "pending:");
                push_role(
                    &mut rendered.presentation,
                    if pending { "yes" } else { "no" },
                    Role::Value,
                );
            }
            if let Disclosure::Known(source) = row.source {
                push_row_field_label(&mut rendered.presentation, "source:");
                push_source_flags(&mut rendered.presentation, source);
            }
        }
    }
    rendered
}

fn no_safe_output(path_supplied: bool) -> Rendered {
    if path_supplied {
        Rendered::message(NO_SAFE_SETTING, Role::Error, true)
    } else {
        Rendered::message(NO_SAFE_SETTINGS, Role::Error, true)
    }
}

async fn show_owner_defaults(scope: &Scope, path: Option<&str>) -> Rendered {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return no_safe_output(path.is_some());
    };
    let Ok(graph) = registry.verify() else {
        return Rendered::message(PRESENTATION_UNAVAILABLE, Role::Error, true);
    };

    let mut metadata: Vec<_> = graph.presentation_metadata_iter().cloned().collect();
    if let Some(path) = path {
        metadata.retain(|entry| {
            display_path(entry.key().path().segments().iter().copied()) == path
        });
    }
    if metadata.is_empty() {
        return no_safe_output(path.is_some());
    }

    let selected = scope.config_store().current();
    let view = PresentationView::Effective;
    let entries = metadata
        .into_iter()
        .map(|metadata| {
            let input = PresentationInput::from_selected_view(
                view,
                Arc::clone(&selected),
                PresentationEvidence::unknown(),
            );
            (PresentationRequest { view, metadata }, input)
        })
        .collect();
    let batch = match PresentationBatch::new(entries, graph.clone()) {
        Ok(batch) => batch,
        Err(_) => return Rendered::message(PRESENTATION_UNAVAILABLE, Role::Error, true),
    };
    let rows = match batch.dispatch(scope).await {
        Ok(rows) => rows,
        Err(_) => return Rendered::message(PRESENTATION_UNAVAILABLE, Role::Error, true),
    };
    render_rows(&rows, false, path.is_some())
}

fn render_status(status: &EditorStatus) -> Rendered {
    let mut rendered = Rendered::popup();
    push_role(
        &mut rendered.presentation,
        "Configuration status:",
        Role::Heading,
    );
    push_status_field(&mut rendered.presentation, "Effective version:", status.effective_version);
    push_status_field(
        &mut rendered.presentation,
        "Pending restart paths:",
        status.pending_paths.len(),
    );
    push_status_field(
        &mut rendered.presentation,
        "Override hint:",
        override_hint_label(status.override_hint),
    );
    push_status_field(
        &mut rendered.presentation,
        "Unsaved entries:",
        status.save.unsaved_entries,
    );
    push_status_field(
        &mut rendered.presentation,
        "Saved-but-masked entries:",
        status.save.saved_but_masked_entries,
    );
    rendered
}

fn push_row_field_label(presentation: &mut Presentation, label: &str) {
    push_static(presentation, "\n  ");
    push_role(presentation, label, Role::Label);
    push_static(presentation, " ");
}

fn push_status_field(
    presentation: &mut Presentation,
    label: &str,
    value: impl fmt::Display,
) {
    push_static(presentation, "\n");
    push_role(presentation, label, Role::Label);
    push_static(presentation, " ");
    push_display_role(presentation, value, Role::Value);
}

fn push_source_flags(presentation: &mut Presentation, source: SourceFlags) {
    let flags = [
        (source.built_in_default, "built-in default"),
        (source.preset_default, "preset default"),
        (source.file, "file"),
        (source.preset_override, "preset override"),
        (source.environment_override, "environment override"),
        (source.temporary_overlay, "temporary overlay"),
        (source.session_override, "session override"),
        (source.agent_override, "agent override"),
    ];
    let mut first = true;
    let mut value = String::new();
    for (present, label) in flags {
        if present {
            if !first {
                value.push_str(", ");
            }
            value.push_str(label);
            first = false;
        }
    }
    if first {
        value.push_str("none");
    }
    push_role(presentation, &value, Role::Value);
}

fn apply_label(apply: rcode_config_contract::ApplyTiming) -> &'static str {
    match apply {
        rcode_config_contract::ApplyTiming::Immediate => "immediate",
        rcode_config_contract::ApplyTiming::NextUse => "next use",
        rcode_config_contract::ApplyTiming::NextTurn => "next turn",
        rcode_config_contract::ApplyTiming::NewSession => "new session",
        rcode_config_contract::ApplyTiming::Restart => "restart",
        rcode_config_contract::ApplyTiming::OwnerDefined(_) => "owner-defined",
    }
}
fn override_hint_label(hint: rcode_config_contract::OverrideHint) -> &'static str {
    match hint {
        rcode_config_contract::OverrideHint::None => "none",
        rcode_config_contract::OverrideHint::Present => "present",
        rcode_config_contract::OverrideHint::Unknown => "unknown",
    }
}

fn push_static(presentation: &mut Presentation, text: &str) {
    presentation.template.push_str(text);
}

fn push_role(presentation: &mut Presentation, text: &str, role: Role) {
    presentation.template.push_str(role_prefix(role));
    presentation.push_literal(text);
    presentation.template.push_str("{reset}");
}

fn push_display(presentation: &mut Presentation, value: impl fmt::Display) {
    let _ = write!(presentation.template, "{value}");
}

fn push_display_role(presentation: &mut Presentation, value: impl fmt::Display, role: Role) {
    presentation.template.push_str(role_prefix(role));
    let _ = write!(presentation.template, "{value}");
    presentation.template.push_str("{reset}");
}

fn role_prefix(role: Role) -> &'static str {
    match role {
        Role::Heading | Role::Path => "{#00FFFF}{bold}",
        Role::Label => "{#FF00FF}{bold}",
        Role::Value => "",
        Role::Notice => "{#00FFFF}",
        Role::Warning => "{#FFFF00}{bold}",
        Role::Error => "{#FF0000}{bold}",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{
        ApplyTiming, FieldPath, OverrideHint, PresentationKey, SafeDisplayValue,
    };

    fn row(value: &str) -> PresentationRow {
        PresentationRow {
            key: PresentationKey::new(
                "test.setting",
                FieldPath::new(&["frontend", "theme.{red}"]),
            ),
            default: Disclosure::Known(Some(SafeDisplayValue::from_owner_projection(value))),
            effective: Disclosure::Known(SafeDisplayValue::from_owner_projection(value)),
            apply: Disclosure::Known(ApplyTiming::Immediate),
            pending: Disclosure::Known(false),
            source: Disclosure::Known(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
        }
    }

    #[test]
    fn projected_literals_cannot_create_markup_or_terminal_controls() {
        let rendered = render_rows(&[row("{bold}secret\u{001b}[31m\u{2028}tail")], false, false);
        let plain = rendered.presentation.plain_text();
        assert!(plain.contains("{bold}secret\\u{1b}[31m\\u{2028}tail"));
        assert!(!plain.contains('\u{001b}'));
        assert!(!plain.contains('\u{2028}'));
        assert!(rendered.presentation.template.contains("{{bold}}secret"));
        assert_eq!(rendered.presentation.target, rcode_protocol::PresentationTarget::Popup);
    }

    #[test]
    fn fallback_without_editor_never_discloses_unattested_values() {
        let rendered = no_safe_output(false);
        assert_eq!(rendered.presentation.plain_text(), NO_SAFE_SETTINGS);
        assert!(rendered.is_error);

        let rendered = no_safe_output(true);
        assert_eq!(rendered.presentation.plain_text(), NO_SAFE_SETTING);
        assert!(rendered.is_error);
    }

    #[test]
    fn inspection_and_status_keep_the_previous_value_free_projection() {
        let inspection = render_rows(&[row("default prompt")], true, false);
        assert_eq!(
            inspection.presentation.plain_text(),
            "Safe configuration settings:\nfrontend.\"theme.{red}\"\n  default: default prompt\n  effective: default prompt\n  apply: immediate\n  pending: no\n  source: built-in default"
        );
        assert_eq!(inspection.presentation.target, rcode_protocol::PresentationTarget::Popup);

        let status = render_status(&EditorStatus {
            effective_version: 7,
            pending_paths: vec![rcode_core::ConfigPath::new(["private", "setting"]).unwrap()],
            override_hint: OverrideHint::Present,
            save: rcode_config_contract::SaveStatus {
                unsaved_entries: 2,
                saved_but_masked_entries: 1,
            },
        });
        let text = status.presentation.plain_text();
        assert!(text.contains("Pending restart paths: 1"));
        assert!(!text.contains("private"));
        assert!(!text.contains("setting"));
        assert_eq!(
            status.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
    }
}
