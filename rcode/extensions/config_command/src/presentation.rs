use crate::completion::display_path;
use rcode_config_contract::{
    parse_editor_path, parse_editor_show_path, BindingRegistry, ConfigEditor, Disclosure,
    DisplayRole, EditorError, EditorStatus, Inspection, InspectionUnavailable,
    PresentationBatch, PresentationEvidence, PresentationInput, PresentationRequest,
    PresentationRow, PresentationView, ProtectedEntry, SafeDisplayValue, SaveWarning,
    SourceFlags,
};
use rcode_core::{ConfigPath, Scope};
use rcode_protocol::Presentation;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::sync::Arc;

const CONFIG_UNAVAILABLE: &str =
    "Configuration editor is unavailable; compose the configuration loader to use this operation.";
const RELOAD_UNAVAILABLE: &str =
    "Configuration reload is unavailable; compose the configuration loader to use this operation.";
const RELOAD_FAILED: &str =
    "Configuration reload failed. Check the configuration source and retry /config reload.";
const RELOAD_SUBMITTED: &str = "Configuration reload requested.";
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
const STATUS_PUBLIC_PATHS_NOTICE: &str = "Only authorized public paths are listed.";
const HIDDEN_VALUE: &str = "<hidden>";
const WITHHELD_VALUE: &str = "<withheld>";
const CONFIG_USAGE: &str =
    "Usage: /config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm] | reload]";

#[derive(Clone, Copy)]
enum Role {
    Heading,
    Key,
    String,
    Number,
    Boolean,
    Marker,
    Delimiter,
    Apply,
    Source,
    Label,
    Value,
    Annotation,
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

pub(super) fn reload_unavailable() -> Rendered {
    Rendered::message(RELOAD_UNAVAILABLE, Role::Error, true)
}

pub(super) fn reload_failed() -> Rendered {
    Rendered::message(RELOAD_FAILED, Role::Error, true)
}

pub(super) fn reload_submitted() -> Rendered {
    Rendered::message(RELOAD_SUBMITTED, Role::Notice, false)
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
    if !matches!(error, EditorError::InvalidPath) {
        if let Some(field) = field {
            append_field(&mut rendered.presentation, field);
        }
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
    let path_supplied = path.is_some();
    let field = path.and_then(canonical_show_field);
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.inspect(path.map(str::to_owned)).await {
            Ok(inspection) => render_inspection(&inspection, path_supplied, field.as_deref()),
            Err(error) => editor_error(&error, EditorAction::Show, field.as_deref()),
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

fn render_inspection(
    inspection: &Inspection,
    path_supplied: bool,
    field: Option<&str>,
) -> Rendered {
    if inspection.rows.is_empty() && inspection.protected.is_empty() {
        return match inspection.unavailable {
            Some(InspectionUnavailable::Unregistered) => unregistered_output(path_supplied, field),
            Some(InspectionUnavailable::Withheld) => withheld_output(path_supplied, field),
            None => unavailable_inspection_output(path_supplied, field),
        };
    }
    let mut rendered = render_show(&inspection.rows, &inspection.protected, true, path_supplied);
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

fn render_show(
    rows: &[PresentationRow],
    protected: &[ProtectedEntry],
    include_effective: bool,
    path_supplied: bool,
) -> Rendered {
    if rows.is_empty() && protected.is_empty() {
        return no_safe_output(path_supplied);
    }
    let mut rendered = Rendered::popup();
    if !rows.is_empty() {
        push_role(
            &mut rendered.presentation,
            "Safe configuration settings:",
            Role::Heading,
        );
        push_static(&mut rendered.presentation, "\n\n");
        render_row_groups(&mut rendered.presentation, rows, include_effective);
    }
    if !protected.is_empty() {
        if !rows.is_empty() {
            push_static(&mut rendered.presentation, "\n\n");
        }
        push_role(
            &mut rendered.presentation,
            "Protected settings:",
            Role::Heading,
        );
        push_static(&mut rendered.presentation, "\n\n");
        render_protected_groups(&mut rendered.presentation, protected);
    }
    rendered
}

fn render_row_groups(
    presentation: &mut Presentation,
    rows: &[PresentationRow],
    include_effective: bool,
) {
    let mut groups: BTreeMap<&'static [&'static str], Vec<&PresentationRow>> = BTreeMap::new();
    for row in rows {
        let segments: &'static [&'static str] = row.key.path().segments();
        let Some((_, parent)) = segments.split_last() else {
            continue;
        };
        let parent: &'static [&'static str] = parent;
        groups.entry(parent).or_default().push(row);
    }
    let mut first_group = true;
    for (parent, group) in groups {
        if !first_group {
            push_static(presentation, "\n\n");
        }
        if !parent.is_empty() {
            push_section_header(presentation, parent.iter().copied());
            push_static(presentation, "\n");
        }
        for (index, row) in group.into_iter().enumerate() {
            if index > 0 {
                push_static(presentation, "\n");
            }
            render_assignment(presentation, row, include_effective);
        }
        first_group = false;
    }
}

fn render_assignment(
    presentation: &mut Presentation,
    row: &PresentationRow,
    include_effective: bool,
) {
    let segments = row.key.path().segments();
    let key = segments.last().copied().unwrap_or("");
    let key_text = display_path([key]);
    push_role(presentation, &key_text, Role::Key);
    push_role(presentation, " = ", Role::Delimiter);
    match &row.effective {
        Disclosure::Known(value) => push_value(presentation, value),
        Disclosure::Withheld => push_role(presentation, WITHHELD_VALUE, Role::Marker),
    }
    push_role(presentation, " ", Role::Delimiter);
    render_annotation(presentation, row, include_effective);
}

fn render_annotation(
    presentation: &mut Presentation,
    row: &PresentationRow,
    include_effective: bool,
) {
    push_role(presentation, "(", Role::Annotation);
    push_role(presentation, "default: ", Role::Annotation);
    render_default(presentation, &row.default);
    push_role(presentation, "; ", Role::Annotation);
    push_role(presentation, "apply: ", Role::Annotation);
    render_apply(presentation, &row.apply);
    push_role(presentation, "; ", Role::Annotation);
    push_role(presentation, "source: ", Role::Annotation);
    render_source(presentation, &row.source);
    if include_effective {
        if let Disclosure::Known(Some(pending)) = &row.pending {
            push_role(presentation, "; ", Role::Annotation);
            push_role(presentation, "pending: ", Role::Annotation);
            push_value(presentation, pending);
        }
        if let Disclosure::Known(Some(origin)) = &row.origin {
            push_role(presentation, "; ", Role::Annotation);
            push_role(presentation, "origin: ", Role::Annotation);
            push_value(presentation, origin);
        }
    }
    push_role(presentation, ")", Role::Annotation);
}

fn render_default(presentation: &mut Presentation, default: &Disclosure<Option<SafeDisplayValue>>) {
    match default {
        Disclosure::Known(Some(value)) => push_value(presentation, value),
        Disclosure::Known(None) => push_role(presentation, "none", Role::Marker),
        Disclosure::Withheld => push_role(presentation, WITHHELD_VALUE, Role::Marker),
    }
}

fn render_apply(
    presentation: &mut Presentation,
    apply: &Disclosure<rcode_config_contract::ApplyTiming>,
) {
    match apply {
        Disclosure::Known(value) => push_role(presentation, apply_label(*value), Role::Apply),
        Disclosure::Withheld => push_role(presentation, WITHHELD_VALUE, Role::Marker),
    }
}

fn render_source(presentation: &mut Presentation, source: &Disclosure<SourceFlags>) {
    match source {
        Disclosure::Known(flags) => {
            let text = source_flags_text(*flags);
            let role = if text == "none" {
                Role::Marker
            } else {
                Role::Source
            };
            push_role(presentation, &text, role);
        }
        Disclosure::Withheld => push_role(presentation, WITHHELD_VALUE, Role::Marker),
    }
}

fn push_value(presentation: &mut Presentation, value: &SafeDisplayValue) {
    let text = value.as_str();
    let mut cursor = 0;
    for (range, role) in value.spans() {
        if cursor < range.start {
            push_role(presentation, &text[cursor..range.start], Role::Delimiter);
        }
        push_role(presentation, &text[range.clone()], display_role(role));
        cursor = range.end;
    }
    if cursor < text.len() {
        push_role(presentation, &text[cursor..], Role::Delimiter);
    }
}

fn display_role(role: DisplayRole) -> Role {
    match role {
        DisplayRole::String => Role::String,
        DisplayRole::Number => Role::Number,
        DisplayRole::Boolean => Role::Boolean,
        DisplayRole::Key => Role::Key,
        DisplayRole::Marker => Role::Marker,
    }
}

fn render_protected_groups(presentation: &mut Presentation, protected: &[ProtectedEntry]) {
    let mut leaves: BTreeMap<&[String], Vec<&str>> = BTreeMap::new();
    let mut subtrees: Vec<&[String]> = Vec::new();
    for entry in protected {
        let segments = entry.path.segments();
        if entry.subtree {
            if !segments.is_empty() {
                subtrees.push(segments);
            }
        } else if let Some((key, parent)) = segments.split_last() {
            leaves.entry(parent).or_default().push(key.as_str());
        }
    }
    subtrees.sort();
    subtrees.dedup();
    for keys in leaves.values_mut() {
        keys.sort();
        keys.dedup();
    }

    let mut started = false;
    for (parent, keys) in &leaves {
        if parent.is_empty() {
            for (index, &key) in keys.iter().enumerate() {
                if index > 0 {
                    push_static(presentation, "\n");
                }
                render_protected_leaf(presentation, key);
                started = true;
            }
            continue;
        }
        if started {
            push_static(presentation, "\n\n");
        }
        push_section_header(presentation, parent.iter());
        push_static(presentation, "\n");
        started = true;
        for (index, &key) in keys.iter().enumerate() {
            if index > 0 {
                push_static(presentation, "\n");
            }
            render_protected_leaf(presentation, key);
        }
    }
    for subtree in &subtrees {
        if started {
            push_static(presentation, "\n\n");
        }
        push_section_header(presentation, subtree.iter());
        push_static(presentation, "\n");
        push_role(presentation, HIDDEN_VALUE, Role::Marker);
        started = true;
    }
}

fn render_protected_leaf(presentation: &mut Presentation, key: &str) {
    let key_text = display_path([key]);
    push_role(presentation, &key_text, Role::Key);
    push_role(presentation, " = ", Role::Delimiter);
    push_role(presentation, HIDDEN_VALUE, Role::Marker);
}

fn push_section_header<I, S>(presentation: &mut Presentation, section: I)
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let header = format!("[{}]", display_path(section));
    push_role(presentation, &header, Role::Heading);
}

fn no_safe_output(path_supplied: bool) -> Rendered {
    if path_supplied {
        Rendered::message(NO_SAFE_SETTING, Role::Error, true)
    } else {
        Rendered::message(NO_SAFE_SETTINGS, Role::Error, true)
    }
}

fn unavailable_inspection_output(path_supplied: bool, field: Option<&str>) -> Rendered {
    let text = if path_supplied {
        "No safely presentable setting is available."
    } else {
        NO_SAFE_SETTINGS
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(field) = field {
        append_field(&mut rendered.presentation, field);
    }
    rendered
}

fn unregistered_output(path_supplied: bool, field: Option<&str>) -> Rendered {
    let text = if path_supplied {
        NO_SAFE_SETTING
    } else {
        NO_REGISTERED_SETTINGS
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(field) = field {
        append_field(&mut rendered.presentation, field);
    }
    rendered
}

fn withheld_output(path_supplied: bool, field: Option<&str>) -> Rendered {
    let text = if path_supplied {
        REGISTERED_BUT_WITHHELD
    } else {
        REGISTERED_SETTINGS_WITHHELD
    };
    let mut rendered = Rendered::message(text, Role::Error, true);
    if let Some(field) = field {
        append_field(&mut rendered.presentation, field);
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
    push_role(presentation, field, Role::Key);
}

fn canonical_field_path(path: &ConfigPath) -> String {
    display_path(path.segments().iter().map(String::as_str))
}

fn canonical_show_field(raw: &str) -> Option<String> {
    parse_editor_show_path(raw)
        .ok()
        .map(|path| canonical_field_path(&path))
}

pub(super) fn canonical_editor_field(raw: &str) -> Option<String> {
    parse_editor_path(raw)
        .ok()
        .map(|path| canonical_field_path(&path))
}

async fn show_owner_defaults(scope: &Scope, path: Option<&str>) -> Rendered {
    let path_supplied = path.is_some();
    let parsed = match path {
        Some(raw) => match parse_editor_show_path(raw) {
            Ok(parsed) => Some(parsed),
            Err(error) => return editor_error(&error, EditorAction::Show, None),
        },
        None => None,
    };
    let field = parsed.as_ref().map(canonical_field_path);
    let field = field.as_deref();
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return loader_defaults_unavailable(field);
    };
    let Ok(graph) = registry.verify() else {
        return presentation_unavailable(field);
    };
    let selector = parsed
        .as_ref()
        .map(|parsed| parsed.segments().to_vec())
        .unwrap_or_default();

    let protected = graph.select_protected_entries(&selector);
    let metadata = graph.select_presentation_metadata(&selector);
    if metadata.is_empty() && protected.is_empty() {
        return if path_supplied {
            unregistered_output(path_supplied, field)
        } else {
            loader_defaults_unavailable(None)
        };
    }

    let selected = scope.config_store().current();
    let view = PresentationView::Effective;
    let entries: Vec<_> = metadata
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
        Err(_) => return presentation_unavailable(field),
    };
    let rows = match batch.dispatch(scope).await {
        Ok(rows) => rows,
        Err(_) => return presentation_unavailable(field),
    };
    if rows.is_empty() && protected.is_empty() {
        return withheld_output(path_supplied, field);
    }
    render_show(&rows, &protected, false, path_supplied)
}

fn render_status(status: &EditorStatus) -> Rendered {
    let mut rendered = Rendered::popup();
    push_role(
        &mut rendered.presentation,
        "Configuration status:",
        Role::Heading,
    );
    push_status_field(
        &mut rendered.presentation,
        "Effective version:",
        status.effective_version,
    );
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
    push_static(&mut rendered.presentation, "\n");
    push_role(
        &mut rendered.presentation,
        STATUS_PUBLIC_PATHS_NOTICE,
        Role::Annotation,
    );
    rendered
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
        push_role(presentation, &display, Role::Key);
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
        push_role(presentation, &display, Role::Key);
    }
}

fn source_flags_text(source: SourceFlags) -> String {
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
    let mut value = String::new();
    for (present, label) in flags {
        if present {
            if !value.is_empty() {
                value.push_str(", ");
            }
            value.push_str(label);
        }
    }
    if value.is_empty() {
        value.push_str("none");
    }
    value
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
        Role::Heading => "{#58A6FF}{bold}",
        Role::Key => "{#C4A7FF}{bold}",
        Role::String => "{#6FCF97}",
        Role::Number => "{#FFB86C}",
        Role::Boolean => "{#B77CFF}",
        Role::Marker => "{#808080}",
        Role::Delimiter => "{#808080}",
        Role::Apply => "{#7DC4FF}",
        Role::Source => "{#4F8FE6}",
        Role::Label => "{#8A9BA8}",
        Role::Value => "{#A0A9B2}",
        Role::Annotation => "{#808080}",
        Role::Notice => "{#8A9BA8}",
        Role::Warning => "{#C8A96A}",
        Role::Error => "{#CF8E8E}{bold}",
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
            default: Disclosure::Known(Some(SafeDisplayValue::string(value))),
            effective: Disclosure::Known(SafeDisplayValue::string(value)),
            apply: Disclosure::Known(ApplyTiming::Immediate),
            pending: Disclosure::Known(None),
            origin: Disclosure::Known(None),
            source: Disclosure::Known(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
        }
    }

    #[test]
    fn projected_literals_cannot_create_markup_or_terminal_controls() {
        let rendered = render_show(
            &[row("{bold}secret\u{001b}[31m\u{2028}tail")],
            &[],
            false,
            false,
        );
        let plain = rendered.presentation.plain_text();
        assert!(plain.contains("secret"));
        assert!(!plain.contains('\u{001b}'));
        assert!(!plain.contains('\u{2028}'));
        assert!(rendered.presentation.template.contains("{{"));
        assert_eq!(
            rendered.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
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
    fn show_groups_rows_by_section_and_status_is_safe() {
        let mut inspection_row = row("default prompt");
        inspection_row.source = Disclosure::Known(SourceFlags {
            built_in_default: true,
            extension_override: true,
            ..SourceFlags::default()
        });
        let inspection = render_show(&[inspection_row], &[], true, false);
        let text = inspection.presentation.plain_text();
        assert!(text.starts_with("Safe configuration settings:\n\n[frontend]\n"));
        assert!(text.contains("\"theme.{red}\" = \"default prompt\""));
        assert!(text.contains(
            "(default: \"default prompt\"; apply: immediate; source: built-in default, extension override)"
        ));
        assert_eq!(
            inspection.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
        let template = &inspection.presentation.template;
        assert!(template.contains("{#58A6FF}{bold}"));
        assert!(template.contains("{#C4A7FF}{bold}"));
        assert!(template.contains("{#6FCF97}"));
        assert!(template.contains("{#7DC4FF}"));
        assert!(template.contains("{#4F8FE6}"));
        assert!(template.contains("{#808080}"));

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
                saved_but_masked_paths: vec![
                    ConfigPath::new(["private", "masked"]).unwrap()
                ],
            },
        });
        let text = status.presentation.plain_text();
        assert!(text.contains("Pending restart paths: 1\n  - private.restart"));
        assert!(text.contains("Unsaved entries: 2"));
        assert!(text.contains("Unsaved paths: 2\n  - private.draft\n  - private.other"));
        assert!(text.contains("Saved-but-masked entries: 1"));
        assert!(text.contains("Saved-but-masked paths: 1\n  - private.masked"));
        assert!(text.ends_with(STATUS_PUBLIC_PATHS_NOTICE));
        assert!(!text.contains("default prompt"));
        assert_eq!(
            status.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
    }

    #[test]
    fn protected_rows_are_separate_and_mask_values_and_subtrees() {
        let protected = vec![
            ProtectedEntry {
                path: ConfigPath::new(["agent", "system_prompt"]).unwrap(),
                subtree: false,
            },
            ProtectedEntry {
                path: ConfigPath::new(["agent", "token"]).unwrap(),
                subtree: false,
            },
            ProtectedEntry {
                path: ConfigPath::new(["providers"]).unwrap(),
                subtree: true,
            },
        ];
        let rendered = render_show(&[], &protected, false, false);
        let text = rendered.presentation.plain_text();
        assert_eq!(
            text,
            "Protected settings:\n\n[agent]\nsystem_prompt = <hidden>\ntoken = <hidden>\n\n[providers]\n<hidden>"
        );
        assert!(!text.contains("\n\n\n"));
        assert!(!text.contains("<withheld>"));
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
        let canonical = canonical_field_path(
            &ConfigPath::new(["missing\n\u{001b}[2J{setting}"]).unwrap(),
        );
        let unregistered = render_inspection(
            &Inspection {
                rows: Vec::new(),
                protected: Vec::new(),
                unavailable: Some(InspectionUnavailable::Unregistered),
            },
            true,
            Some(&canonical),
        );
        let withheld = render_inspection(
            &Inspection {
                rows: Vec::new(),
                protected: Vec::new(),
                unavailable: Some(InspectionUnavailable::Withheld),
            },
            true,
            Some(&canonical),
        );
        let unregistered_text = unregistered.presentation.plain_text();
        let withheld_text = withheld.presentation.plain_text();
        assert!(unregistered_text.contains("No safe setting is registered for that path."));
        assert!(withheld_text.contains("registered, but its configuration evidence is withheld"));
        assert!(unregistered_text.contains(&format!("Field: {canonical}")));
        assert!(!unregistered_text.contains('\u{001b}'));
        assert_ne!(unregistered_text, withheld_text);

        let missing_field = render_inspection(
            &Inspection {
                rows: Vec::new(),
                protected: Vec::new(),
                unavailable: Some(InspectionUnavailable::Unregistered),
            },
            true,
            None,
        );
        assert!(!missing_field.presentation.plain_text().contains("Field:"));
    }

    #[test]
    fn editor_errors_escape_fields_name_known_sources_and_suggest_actions() {
        let invalid_path = editor_error(
            &EditorError::InvalidPath,
            EditorAction::Set,
            Some("bad = \"draft-value\""),
        );
        let text = invalid_path.presentation.plain_text();
        assert!(text.contains("Configuration field path is invalid."));
        assert!(!text.contains("Field:"));
        assert!(!text.contains("draft-value"));
        assert!(!text.contains("bad ="));
        assert!(text.contains("Suggested action: Use /config show"));

        let canonical =
            canonical_field_path(&ConfigPath::new(["bad\n\u{001b}[2J{field}"]).unwrap());
        let rejected =
            editor_error(&EditorError::InvalidInput, EditorAction::Set, Some(&canonical));
        let text = rejected.presentation.plain_text();
        assert!(text.contains(&format!("Field: {canonical}")));
        assert!(text.contains("Suggested action: Use /config show"));
        assert!(!text.contains('\u{001b}'));
        assert!(rejected.presentation.template.contains("{{field}}"));

        let conflict = editor_error(&EditorError::Conflict, EditorAction::Save, None);
        let conflict_text = conflict.presentation.plain_text();
        assert!(conflict_text.contains("Source category: active TOML file"));
        assert!(conflict_text.contains("fresh preview"));
    }
}
