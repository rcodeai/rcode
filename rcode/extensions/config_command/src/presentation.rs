use crate::completion::display_path;
use rcode_config_contract::{
    BindingRegistry, ConfigEditor, Disclosure, EditorError, EditorStatus, Inspection,
    InspectionUnavailable, PresentationBatch, PresentationEvidence, PresentationInput,
    PresentationRequest, PresentationRow, PresentationView, SaveWarning, SourceFlags,
};
use rcode_core::{ConfigPath, Scope};
use rcode_protocol::Presentation;
use std::fmt::{self, Write as _};
use std::sync::Arc;

const CONFIG_UNAVAILABLE: &str =
    "Configuration editor is unavailable; compose the configuration loader to use this operation.";
const LOADER_DEFAULTS_UNAVAILABLE: &str =
    "Configuration loader is unavailable; only owner-attested defaults can be shown.";
const NO_SAFE_SETTINGS: &str = "No safely presentable settings.";
const NO_REGISTERED_SETTINGS: &str = "No settings are registered for safe display.";
const NO_SAFE_SETTING: &str =
    "No safe setting is registered for that path. Use /config show without a path to browse registered settings.";
const REGISTERED_BUT_WITHHELD: &str =
    "This setting is registered, but its configuration evidence is withheld. Try /config show without a path to inspect other safe settings.";
const REGISTERED_SETTINGS_WITHHELD: &str =
    "Registered settings are withheld because their configuration evidence is unavailable.";
const PRESENTATION_UNAVAILABLE: &str = "Configuration presentation is unavailable.";
const INVALID_CONFIRMATION: &str =
    "Save confirmation is no longer valid. Run /config save again to review a fresh preview.";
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
#[derive(Clone, Copy)]
pub(super) enum EditorAction {
    Show,
    Status,
    Set,
    Unset,
    Save,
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
    Rendered::message(
        "No save confirmation is pending. Run /config save to create a preview first.",
        Role::Notice,
        false,
    )
}

pub(super) fn invalid_confirmation() -> Rendered {
    Rendered::message(INVALID_CONFIRMATION, Role::Error, true)
}

pub(super) fn change_submitted() -> Rendered {
    Rendered::message("Configuration change submitted.", Role::Notice, false)
}

pub(super) fn no_entries() -> Rendered {
    Rendered::message(
        "No configuration entries to save. Use /config set <path> <value> to stage a change.",
        Role::Notice,
        false,
    )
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

pub(super) fn editor_error(
    error: &EditorError,
    action: EditorAction,
    field: Option<&str>,
) -> Rendered {
    let message = match (error, action) {
        (EditorError::InvalidPath, _) => "Configuration field path is invalid.",
        (EditorError::InvalidInput, _) => "Configuration input was rejected.",
        (EditorError::ValidationRejected, _) => "Configuration change was rejected.",
        (EditorError::SourceUnavailable, EditorAction::Save) => {
            "The active TOML file is unavailable."
        }
        (EditorError::SourceUnavailable, _) => "Configuration source is unavailable.",
        (EditorError::Conflict, EditorAction::Save) => {
            "The active TOML file changed; it was not overwritten."
        }
        (EditorError::Conflict, _) => "Configuration changed while the edit was being applied.",
        (EditorError::InvalidConfirmation, _) => INVALID_CONFIRMATION,
        (EditorError::SaveFailed, _) => "The active TOML file could not be saved.",
        (EditorError::Cancelled, _) => "Configuration operation was cancelled.",
        (EditorError::TerminalObserverPanic { .. }, _) => {
            "Configuration editing is disabled after an internal observer failure."
        }
    };
    let mut rendered = Rendered::message(message, Role::Error, true);
    if let Some(field) = field {
        append_field(&mut rendered.presentation, field);
    }
    if let Some(source) = source_category(error, action) {
        push_static(&mut rendered.presentation, "\n");
        push_role(&mut rendered.presentation, "Source category:", Role::Label);
        push_static(&mut rendered.presentation, " ");
        push_role(&mut rendered.presentation, source, Role::Value);
    }
    push_static(&mut rendered.presentation, "\n");
    push_role(&mut rendered.presentation, "Suggested action:", Role::Label);
    push_static(&mut rendered.presentation, " ");
    push_role(
        &mut rendered.presentation,
        suggested_action(error, action),
        Role::Notice,
    );
    rendered
}

fn source_category(error: &EditorError, action: EditorAction) -> Option<&'static str> {
    match (error, action) {
        (EditorError::SourceUnavailable, EditorAction::Save)
        | (EditorError::Conflict, EditorAction::Save)
        | (EditorError::SaveFailed, EditorAction::Save) => Some("active TOML file"),
        (EditorError::SourceUnavailable, _) => Some("configuration source"),
        _ => None,
    }
}

fn suggested_action(error: &EditorError, action: EditorAction) -> &'static str {
    match (action, error) {
        (_, EditorError::TerminalObserverPanic { .. }) => {
            "Restart the application before making further configuration changes."
        }
        (_, EditorError::Cancelled) => "Repeat the command if you still want to continue.",
        (EditorAction::Show, EditorError::InvalidPath) => {
            "Use /config show without a path to browse safely registered settings."
        }
        (EditorAction::Show, _) => {
            "Retry /config show; unavailable or unsafe settings remain withheld."
        }
        (EditorAction::Status, _) => {
            "Retry /config status after the configuration source is available."
        }
        (EditorAction::Set, _) => {
            "Use /config show to find a setting path, then retry /config set with a valid TOML value."
        }
        (EditorAction::Unset, _) => {
            "Use /config show to verify the setting, then retry /config unset."
        }
        (EditorAction::Save, EditorError::SourceUnavailable) => {
            "Select an existing TOML file, then run /config save again."
        }
        (EditorAction::Save, EditorError::Conflict) => {
            "Run /config save again to review a fresh preview before confirming."
        }
        (EditorAction::Save, EditorError::SaveFailed) => {
            "Check the active TOML file, then run /config save again."
        }
        (EditorAction::Save, EditorError::InvalidConfirmation) => {
            "Run /config save again to create a fresh preview."
        }
        (EditorAction::Save, _) => {
            "Review /config status, then run /config save for a fresh preview."
        }
    }
}

pub(super) async fn show(scope: &Scope, path: Option<&str>) -> Rendered {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.inspect(path.map(str::to_owned)).await {
            Ok(inspection) => render_inspection(&inspection, path),
            Err(error) => editor_error(&error, EditorAction::Show, path),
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
        Err(error) => editor_error(&error, EditorAction::Status, None),
    }
}

pub(super) fn save_confirmation(
    warnings: &[SaveWarning],
    paths: &[ConfigPath],
    masked_paths: &[ConfigPath],
) -> Rendered {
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
    push_path_list(&mut rendered.presentation, "Staged paths:", paths);
    push_path_list(&mut rendered.presentation, "Masked paths:", masked_paths);
    push_static(&mut rendered.presentation, "\n");
    push_role(
        &mut rendered.presentation,
        "Run /config save confirm to continue.",
        Role::Notice,
    );
    rendered
}

fn render_inspection(inspection: &Inspection, path: Option<&str>) -> Rendered {
    if inspection.rows.is_empty() {
        return match inspection.unavailable {
            Some(InspectionUnavailable::Unregistered) => unregistered_output(path),
            Some(InspectionUnavailable::Withheld) => withheld_output(path),
            None => unavailable_inspection_output(path),
        };
    }
    let mut rendered = render_rows(&inspection.rows, true, path.is_some());
    if matches!(inspection.unavailable, Some(InspectionUnavailable::Withheld)) {
        push_static(&mut rendered.presentation, "\n");
        push_role(
            &mut rendered.presentation,
            "Some registered settings were withheld because their configuration evidence is unavailable.",
            Role::Warning,
        );
    }
    rendered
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

fn unavailable_inspection_output(path: Option<&str>) -> Rendered {
    let text = if path.is_some() {
        "No safely presentable setting is available."
    } else {
        NO_SAFE_SETTINGS
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(path) = path {
        append_field(&mut rendered.presentation, path);
    }
    rendered
}

fn unregistered_output(path: Option<&str>) -> Rendered {
    let text = if path.is_some() {
        NO_SAFE_SETTING
    } else {
        NO_REGISTERED_SETTINGS
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(path) = path {
        append_field(&mut rendered.presentation, path);
    }
    rendered
}

fn withheld_output(path: Option<&str>) -> Rendered {
    let text = if path.is_some() {
        REGISTERED_BUT_WITHHELD
    } else {
        REGISTERED_SETTINGS_WITHHELD
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(path) = path {
        append_field(&mut rendered.presentation, path);
    }
    rendered
}

fn loader_defaults_unavailable(path: Option<&str>) -> Rendered {
    let mut rendered = Rendered::message(LOADER_DEFAULTS_UNAVAILABLE, Role::Error, true);
    if let Some(path) = path {
        append_field(&mut rendered.presentation, path);
    }
    rendered
}

fn presentation_unavailable(path: Option<&str>) -> Rendered {
    let mut rendered = Rendered::message(PRESENTATION_UNAVAILABLE, Role::Error, true);
    if let Some(path) = path {
        append_field(&mut rendered.presentation, path);
    }
    rendered
}

fn append_field(presentation: &mut Presentation, field: &str) {
    push_static(presentation, "\n");
    push_role(presentation, "Field:", Role::Label);
    push_static(presentation, " ");
    push_role(presentation, field, Role::Path);
}

async fn show_owner_defaults(scope: &Scope, path: Option<&str>) -> Rendered {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return loader_defaults_unavailable(path);
    };
    let Ok(graph) = registry.verify() else {
        return presentation_unavailable(path);
    };

    let mut metadata: Vec<_> = graph.presentation_metadata_iter().cloned().collect();
    if let Some(path) = path {
        metadata.retain(|entry| {
            display_path(entry.key().path().segments().iter().copied()) == path
        });
    }
    if metadata.is_empty() {
        return if path.is_some() {
            unregistered_output(path)
        } else {
            loader_defaults_unavailable(None)
        };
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
        Err(_) => return presentation_unavailable(path),
    };
    let rows = match batch.dispatch(scope).await {
        Ok(rows) => rows,
        Err(_) => return presentation_unavailable(path),
    };
    if rows.is_empty() {
        return withheld_output(path);
    }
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
    push_status_paths(
        &mut rendered.presentation,
        "Pending restart paths:",
        &status.pending_paths,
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
    push_status_paths(
        &mut rendered.presentation,
        "Unsaved paths:",
        &status.save.unsaved_paths,
    );
    push_status_field(
        &mut rendered.presentation,
        "Saved-but-masked entries:",
        status.save.saved_but_masked_entries,
    );
    push_status_paths(
        &mut rendered.presentation,
        "Saved-but-masked paths:",
        &status.save.saved_but_masked_paths,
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

fn push_status_paths(presentation: &mut Presentation, label: &str, paths: &[ConfigPath]) {
    push_static(presentation, "\n");
    push_role(presentation, label, Role::Label);
    if paths.is_empty() {
        push_static(presentation, " ");
        push_role(presentation, "none", Role::Value);
        return;
    }
    push_static(presentation, " ");
    push_display_role(presentation, paths.len(), Role::Value);
    for path in paths {
        push_static(presentation, "\n  - ");
        let display = display_path(path.segments().iter().map(String::as_str));
        push_role(presentation, &display, Role::Path);
    }
}

fn push_path_list(presentation: &mut Presentation, label: &str, paths: &[ConfigPath]) {
    push_static(presentation, "\n");
    push_role(presentation, label, Role::Label);
    if paths.is_empty() {
        push_static(presentation, " ");
        push_role(presentation, "none", Role::Value);
        return;
    }
    for path in paths {
        push_static(presentation, "\n  - ");
        let display = display_path(path.segments().iter().map(String::as_str));
        push_role(presentation, &display, Role::Path);
    }
}

fn push_source_flags(presentation: &mut Presentation, source: SourceFlags) {
    let flags = [
        (source.built_in_default, "built-in default"),
        (source.preset_default, "preset default"),
        (source.file, "file"),
        (source.preset_override, "preset override"),
        (source.environment_override, "environment override"),
        (source.extension_override, "extension override"),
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
    fn inspection_and_status_render_private_paths_without_values() {
        let mut inspection_row = row("default prompt");
        inspection_row.source = Disclosure::Known(SourceFlags {
            built_in_default: true,
            extension_override: true,
            ..SourceFlags::default()
        });
        let inspection = render_rows(&[inspection_row], true, false);
        assert_eq!(
            inspection.presentation.plain_text(),
            "Safe configuration settings:\nfrontend.\"theme.{red}\"\n  default: default prompt\n  effective: default prompt\n  apply: immediate\n  pending: no\n  source: built-in default, extension override"
        );
        assert_eq!(inspection.presentation.target, rcode_protocol::PresentationTarget::Popup);

        let status = render_status(&EditorStatus {
            effective_version: 7,
            pending_paths: vec![ConfigPath::new(["private", "restart"]).unwrap()],
            override_hint: OverrideHint::Present,
            save: rcode_config_contract::SaveStatus {
                unsaved_entries: 2,
                saved_but_masked_entries: 1,
                unsaved_paths: vec![
                    ConfigPath::new(["private", "draft"]).unwrap(),
                    ConfigPath::new(["private", "other"]).unwrap(),
                ],
                saved_but_masked_paths: vec![ConfigPath::new(["private", "masked"]).unwrap()],
            },
        });
        let text = status.presentation.plain_text();
        assert!(text.contains("Pending restart paths: 1\n  - private.restart"));
        assert!(text.contains("Unsaved entries: 2"));
        assert!(text.contains("Unsaved paths: 2\n  - private.draft\n  - private.other"));
        assert!(text.contains("Saved-but-masked entries: 1"));
        assert!(text.contains("Saved-but-masked paths: 1\n  - private.masked"));
        assert!(!text.contains("default prompt"));
        assert_eq!(
            status.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
    }

    #[test]
    fn save_preview_lists_all_staged_and_masked_paths() {
        let staged = vec![
            ConfigPath::new(["frontend", "theme"]).unwrap(),
            ConfigPath::new(["providers", "token"]).unwrap(),
        ];
        let masked = vec![ConfigPath::new(["providers", "token"]).unwrap()];
        let preview = save_confirmation(&[SaveWarning::MaskedEntry], &staged, &masked);
        let text = preview.presentation.plain_text();
        assert!(text.contains("Staged paths:\n  - frontend.theme\n  - providers.token"));
        assert!(text.contains("Masked paths:\n  - providers.token"));
        assert!(!text.contains("confirmation token"));
        assert_eq!(
            preview.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
    }

    #[test]
    fn inspection_reports_unregistered_and_withheld_paths_separately() {
        let path = "missing\n\u{001b}[2J{setting}";
        let unregistered = render_inspection(
            &Inspection {
                rows: Vec::new(),
                unavailable: Some(InspectionUnavailable::Unregistered),
            },
            Some(path),
        );
        let withheld = render_inspection(
            &Inspection {
                rows: Vec::new(),
                unavailable: Some(InspectionUnavailable::Withheld),
            },
            Some(path),
        );
        let unregistered_text = unregistered.presentation.plain_text();
        let withheld_text = withheld.presentation.plain_text();
        assert!(unregistered_text.contains("No safe setting is registered for that path."));
        assert!(withheld_text.contains("registered, but its configuration evidence is withheld"));
        assert!(unregistered_text.contains("Field: missing\\n\\u{1b}[2J{setting}"));
        assert!(!unregistered_text.contains('\u{001b}'));
        assert_ne!(unregistered_text, withheld_text);
    }

    #[test]
    fn editor_errors_escape_fields_name_known_sources_and_suggest_actions() {
        let invalid_path = editor_error(
            &EditorError::InvalidPath,
            EditorAction::Set,
            Some("bad\n\u{001b}[2J{field}"),
        );
        let text = invalid_path.presentation.plain_text();
        assert!(text.contains("Field: bad\\n\\u{1b}[2J{field}"));
        assert!(text.contains("Suggested action: Use /config show"));
        assert!(!text.contains('\u{001b}'));
        assert!(invalid_path.presentation.template.contains("{{field}}"));

        let conflict = editor_error(&EditorError::Conflict, EditorAction::Save, None);
        let conflict_text = conflict.presentation.plain_text();
        assert!(conflict_text.contains("Source category: active TOML file"));
        assert!(conflict_text.contains("fresh preview"));
    }
}
