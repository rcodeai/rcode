use crate::completion::display_path;
use rcode_config_contract::{
    parse_editor_path, parse_editor_show_path, BindingRegistry, ConfigEditor, ConfigScope, Disclosure,
    DisplayRole, EditorError, EditorStatus, EffectiveOrigin, Inspection, InspectionUnavailable,
    NestedMemberInspection, PresentationBatch, PresentationEvidence, PresentationInput,
    PresentationRequest, PresentationRow, PresentationView, ProjectFile, ProtectedEntry,
    ProtectedPathSegment, SafeDisplayValue, SaveWarning, SourceFlags,
};
use rcode_core::{ConfigDiagnostic, ConfigPath, CoreError, Scope};
use rcode_protocol::{CommandInvocation, CommandSpec, Presentation};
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
const NO_FILTER_MATCH: &str = "No safely presentable settings match the requested filters.";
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
const TABLE_MARKER: &str = "<table>";
const TABLE_ARRAY_MARKER: &str = "<array of tables>";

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

#[derive(Clone, Copy, Default)]
pub(super) struct ShowFilters {
    source: Option<SourceFilter>,
    apply: Option<ApplyFilter>,
    pending: Option<bool>,
    origin: Option<bool>,
    effective_origin: Option<EffectiveOrigin>,
    default: Option<bool>,
}

#[derive(Clone, Copy)]
enum SourceFilter {
    BuiltInDefault,
    PresetDefault,
    File,
    PresetOverride,
    EnvironmentOverride,
    ExtensionOverride,
    TemporaryOverlay,
    ProjectShared,
    ProjectLocal,
}

#[derive(Clone, Copy)]
enum ApplyFilter {
    Immediate,
    NextUse,
    NextTurn,
    NewSession,
    Restart,
    OwnerDefined,
}

impl SourceFilter {
    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "built-in-default" => Self::BuiltInDefault,
            "preset-default" => Self::PresetDefault,
            "file" => Self::File,
            "preset-override" => Self::PresetOverride,
            "environment-override" => Self::EnvironmentOverride,
            "extension-override" => Self::ExtensionOverride,
            "temporary-overlay" => Self::TemporaryOverlay,
            "project-shared" => Self::ProjectShared,
            "project-local" => Self::ProjectLocal,
            _ => return None,
        })
    }

    fn matches(self, flags: SourceFlags) -> bool {
        match self {
            Self::BuiltInDefault => flags.built_in_default,
            Self::PresetDefault => flags.preset_default,
            Self::File => flags.file,
            Self::PresetOverride => flags.preset_override,
            Self::EnvironmentOverride => flags.environment_override,
            Self::ExtensionOverride => flags.extension_override,
            Self::TemporaryOverlay => flags.temporary_overlay,
            Self::ProjectShared => flags.matches_project_shared_filter(),
            Self::ProjectLocal => flags.matches_project_local_filter(),
        }
    }
}

fn effective_origin_filter(value: &str) -> Option<EffectiveOrigin> {
    match value {
        "global" => Some(EffectiveOrigin::Global),
        "workspace" => Some(EffectiveOrigin::Workspace),
        "mixed" => Some(EffectiveOrigin::Mixed),
        _ => None,
    }
}

fn effective_origin_label(origin: EffectiveOrigin) -> &'static str {
    match origin {
        EffectiveOrigin::Global => "global",
        EffectiveOrigin::Workspace => "workspace",
        EffectiveOrigin::Mixed => "mixed",
    }
}

impl ApplyFilter {
    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "immediate" => Self::Immediate,
            "next-use" => Self::NextUse,
            "next-turn" => Self::NextTurn,
            "new-session" => Self::NewSession,
            "restart" => Self::Restart,
            "owner-defined" => Self::OwnerDefined,
            _ => return None,
        })
    }

    fn matches(self, apply: rcode_config_contract::ApplyTiming) -> bool {
        use rcode_config_contract::ApplyTiming;
        match (self, apply) {
            (Self::Immediate, ApplyTiming::Immediate)
            | (Self::NextUse, ApplyTiming::NextUse)
            | (Self::NextTurn, ApplyTiming::NextTurn)
            | (Self::NewSession, ApplyTiming::NewSession)
            | (Self::Restart, ApplyTiming::Restart)
            | (Self::OwnerDefined, ApplyTiming::OwnerDefined(_)) => true,
            _ => false,
        }
    }
}

impl ShowFilters {
    /// Projects only supplied option occurrences from a strictly parsed show invocation (`CCM-API-02`).
    pub(super) fn from_invocation(invocation: &CommandInvocation) -> Option<Self> {
        let mut filters = Self::default();
        for option in &invocation.options {
            let value = option.value.as_deref()?;
            match option.name.as_str() {
                "source" => filters.source = Some(SourceFilter::parse(value)?),
                "apply" => filters.apply = Some(ApplyFilter::parse(value)?),
                "pending" => filters.pending = Some(parse_presence(value)?),
                "origin" => filters.origin = Some(parse_presence(value)?),
                "effective-origin" => {
                    filters.effective_origin = Some(effective_origin_filter(value)?)
                }
                "default" => filters.default = Some(parse_presence(value)?),
                "scope" => {}
                _ => return None,
            }
        }
        Some(filters)
    }

    fn is_filtered(self) -> bool {
        self.source.is_some()
            || self.apply.is_some()
            || self.pending.is_some()
            || self.origin.is_some()
            || self.effective_origin.is_some()
            || self.default.is_some()
    }

    fn matches(self, row: &PresentationRow) -> bool {
        let source = match (self.source, &row.source) {
            (None, _) => true,
            (Some(filter), Disclosure::Known(flags)) => filter.matches(*flags),
            (Some(_), Disclosure::Withheld) => false,
        };
        let apply = match (self.apply, &row.apply) {
            (None, _) => true,
            (Some(filter), Disclosure::Known(apply)) => filter.matches(*apply),
            (Some(_), Disclosure::Withheld) => false,
        };
        let effective_origin = match self.effective_origin {
            None => true,
            Some(expected) => {
                matches!(row.effective_origin, Disclosure::Known(actual) if actual == expected)
            }
        };
        source
            && apply
            && effective_origin
            && presence_matches(self.pending, &row.pending)
            && presence_matches(self.origin, &row.origin)
            && presence_matches(self.default, &row.default)
    }
}

fn parse_presence(value: &str) -> Option<bool> {
    match value {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn presence_matches(
    expected: Option<bool>,
    field: &Disclosure<Option<SafeDisplayValue>>,
) -> bool {
    match expected {
        None => true,
        Some(true) => matches!(field, Disclosure::Known(Some(_))),
        Some(false) => matches!(field, Disclosure::Known(None)),
    }
}

pub(super) fn usage(spec: &CommandSpec) -> Rendered {
    Rendered::message(&spec.usage(), Role::Notice, false)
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

pub(super) fn reload_error(error: &CoreError) -> Rendered {
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            let mut rendered =
                Rendered::message("Configuration reload failed.", Role::Error, true);
            append_diagnostic(&mut rendered.presentation, reason);
            push_static(&mut rendered.presentation, "\n");
            push_role(&mut rendered.presentation, "Suggested action:", Role::Label);
            push_static(&mut rendered.presentation, " ");
            push_role(
                &mut rendered.presentation,
                "Check the configuration source and retry /config reload.",
                Role::Notice,
            );
            rendered
        }
        CoreError::Cancelled => Rendered::message(
            "Configuration reload was cancelled. Repeat /config reload if you still want to reload.",
            Role::Error,
            true,
        ),
        CoreError::ConfigObserverPanicked { .. } => Rendered::message(
            "Configuration reload failed after an internal observer failure; commit status is unknown. Restart the application before retrying.",
            Role::Error,
            true,
        ),
        CoreError::ConfigStoreNotReady => Rendered::message(
            "Configuration reload is unavailable until startup completes. Retry /config reload after startup completes.",
            Role::Error,
            true,
        ),
        _ => reload_failed(),
    }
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

pub(super) fn stale_confirmation() -> Rendered {
    Rendered::message(
        "Save confirmation was not consumed: the requested target or session does not match the pending preview.",
        Role::Notice,
        false,
    )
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
        (EditorError::ValidationRejected(_), _) => "Configuration change was rejected.",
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
    if let EditorError::ValidationRejected(diagnostic) = error {
        append_diagnostic(&mut rendered.presentation, diagnostic);
    }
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

pub(super) async fn show(scope: &Scope, path: Option<&str>, filters: ShowFilters) -> Rendered {
    show_scoped(scope, path, filters, ConfigScope::Global).await
}

pub(super) async fn show_scoped(
    scope: &Scope,
    path: Option<&str>,
    filters: ShowFilters,
    config_scope: ConfigScope,
) -> Rendered {
    let path_supplied = path.is_some();
    let field = path.and_then(canonical_show_field);
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        let result = match config_scope {
            ConfigScope::Global => editor.inspect(path.map(str::to_owned)).await,
            workspace @ ConfigScope::Workspace { .. } => {
                editor.inspect_scoped(path.map(str::to_owned), workspace).await
            }
        };
        return match result {
            Ok(inspection) => render_inspection(&inspection, path_supplied, field.as_deref(), filters),
            Err(error) => editor_error(&error, EditorAction::Show, field.as_deref()),
        };
    }
    if matches!(config_scope, ConfigScope::Workspace { .. }) {
        return unavailable();
    }
    show_owner_defaults(scope, path, filters).await
}

pub(super) async fn status(scope: &Scope) -> Rendered {
    status_scoped(scope, ConfigScope::Global).await
}

pub(super) async fn status_scoped(scope: &Scope, config_scope: ConfigScope) -> Rendered {
    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
        return unavailable();
    };
    let result = match config_scope {
        ConfigScope::Global => editor.status().await,
        workspace @ ConfigScope::Workspace { .. } => editor.status_scoped(workspace).await,
    };
    match result {
        Ok(status) => render_status(&status),
        Err(error) => editor_error(&error, EditorAction::Status, None),
    }
}

pub(super) fn save_confirmation(
    warnings: &[SaveWarning],
    paths: &[ConfigPath],
    masked_paths: &[ConfigPath],
    target: Option<ProjectFile>,
) -> Rendered {
    let mut rendered = Rendered::popup();
    push_role(
        &mut rendered.presentation,
        "Save confirmation required:",
        Role::Heading,
    );
    if let Some(file) = target {
        push_static(&mut rendered.presentation, "\n");
        push_role(&mut rendered.presentation, "Target:", Role::Label);
        push_static(&mut rendered.presentation, " ");
        push_role(&mut rendered.presentation, project_target_label(file), Role::Value);
    }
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
    match target {
        None => push_role(
            &mut rendered.presentation,
            "Run /config save confirm to continue.",
            Role::Notice,
        ),
        Some(file) => {
            let command = format!(
                "Run /config save confirm --target {} to continue.",
                project_target_option(file)
            );
            push_role(&mut rendered.presentation, &command, Role::Notice);
        }
    }
    rendered
}

fn project_target_label(file: ProjectFile) -> &'static str {
    match file {
        ProjectFile::Shared => "project shared",
        ProjectFile::Local => "project local",
    }
}

fn project_target_option(file: ProjectFile) -> &'static str {
    match file {
        ProjectFile::Shared => "project-shared",
        ProjectFile::Local => "project-local",
    }
}

fn project_target_file(file: ProjectFile) -> &'static str {
    match file {
        ProjectFile::Shared => ".rcode/config.toml",
        ProjectFile::Local => ".rcode/config.local.toml",
    }
}

pub(super) fn project_saved(
    file: ProjectFile,
    entry_count: usize,
    saved_but_masked: usize,
    revision: u64,
) -> Rendered {
    let mut rendered = Rendered {
        presentation: Presentation::message(String::new()),
        is_error: false,
    };
    rendered.presentation.template.push_str(role_prefix(Role::Notice));
    let _ = write!(
        rendered.presentation.template,
        "Saved {entry_count} entries to {} ({}); {saved_but_masked} remain in the project overlay; workspace publication revision {revision}.{{reset}}",
        project_target_label(file),
        project_target_file(file),
    );
    rendered
}

pub(super) fn project_saved_unpublished(
    file: ProjectFile,
    entry_count: usize,
    saved_but_masked: usize,
) -> Rendered {
    let mut rendered = Rendered {
        presentation: Presentation::message(String::new()),
        is_error: false,
    };
    rendered.presentation.template.push_str(role_prefix(Role::Notice));
    let _ = write!(
        rendered.presentation.template,
        "Saved {entry_count} entries to {} ({}) on disk, but this save committed no new workspace publication ({saved_but_masked} remain in the project overlay). The confirmation token is consumed and the file was not rolled back. Do not retry automatically; reconcile with fresh /config show or /config status reads before any new explicit save.{{reset}}",
        project_target_label(file),
        project_target_file(file),
    );
    rendered
}

fn render_inspection(
    inspection: &Inspection,
    path_supplied: bool,
    field: Option<&str>,
    filters: ShowFilters,
) -> Rendered {
    if let Some(nested) = &inspection.nested {
        if filters.is_filtered() {
            return no_filter_match_output();
        }
        return render_nested_member(nested);
    }
    if inspection.rows.is_empty() && inspection.protected.is_empty() {
        return match inspection.unavailable {
            Some(InspectionUnavailable::Unregistered) => unregistered_output(path_supplied, field),
            Some(InspectionUnavailable::Withheld) => withheld_output(path_supplied, field),
            None => unavailable_inspection_output(path_supplied, field),
        };
    }
    if filters.is_filtered() {
        let rows: Vec<&PresentationRow> = inspection
            .rows
            .iter()
            .filter(|row| filters.matches(row))
            .collect();
        if rows.is_empty() {
            return no_filter_match_output();
        }
        return render_show_rows(rows, &[], true, path_supplied);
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

// Spec: CCM-API-01/02. The member is already released by the editor.
fn render_nested_member(nested: &NestedMemberInspection) -> Rendered {
    let mut rendered = Rendered::popup();
    rendered.presentation.quote_blocks = true;
    push_role(&mut rendered.presentation, "Safe configuration settings:", Role::Heading);
    push_static(&mut rendered.presentation, "\n\n");
    let segments = nested.path.segments();
    let Some((key, parent)) = segments.split_last() else { return rendered };
    if !parent.is_empty() {
        push_section_header(&mut rendered.presentation, parent.iter().map(String::as_str));
        push_static(&mut rendered.presentation, "\n");
    }
    push_role(&mut rendered.presentation, &display_path([key]), Role::Key);
    push_role(&mut rendered.presentation, " = ", Role::Delimiter);
    push_projected_value(&mut rendered.presentation, &nested.value);
    if has_quoted_sections(&nested.value) {
        push_static(&mut rendered.presentation, "\n\n");
        let mut path = segments.to_vec();
        render_view_value(
            &mut rendered.presentation,
            &mut path,
            "(effective)",
            "(effective)",
            &nested.value,
            1,
            &mut false,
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
    render_show_rows(rows.iter(), protected, include_effective, path_supplied)
}

fn render_show_rows<'a>(
    rows: impl IntoIterator<Item = &'a PresentationRow>,
    protected: &[ProtectedEntry],
    include_effective: bool,
    path_supplied: bool,
) -> Rendered {
    let rows: Vec<&PresentationRow> = rows.into_iter().collect();
    if rows.is_empty() && protected.is_empty() {
        return no_safe_output(path_supplied);
    }
    let mut rendered = Rendered::popup();
    rendered.presentation.quote_blocks = true;
    if !rows.is_empty() {
        push_role(
            &mut rendered.presentation,
            "Safe configuration settings:",
            Role::Heading,
        );
        push_static(&mut rendered.presentation, "\n\n");
        render_row_groups(&mut rendered.presentation, &rows, include_effective);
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
    rows: &[&PresentationRow],
    include_effective: bool,
) {
    let mut groups: BTreeMap<&'static [&'static str], Vec<&PresentationRow>> = BTreeMap::new();
    for &row in rows {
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
        let mut previous_had_sections = false;
        for (index, row) in group.into_iter().enumerate() {
            if index > 0 {
                if previous_had_sections {
                    push_static(presentation, "\n\n");
                } else {
                    push_static(presentation, "\n");
                }
            }
            render_assignment(presentation, row, include_effective);
            previous_had_sections = render_quoted_sections(presentation, row, include_effective);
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
        Disclosure::Known(value) => push_projected_value(presentation, value),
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
        if let Disclosure::Known(origin) = row.effective_origin {
            push_role(presentation, "; ", Role::Annotation);
            push_role(presentation, "effective origin: ", Role::Annotation);
            push_role(presentation, effective_origin_label(origin), Role::Value);
        }
        if let Disclosure::Known(Some(pending)) = &row.pending {
            push_role(presentation, "; ", Role::Annotation);
            push_role(presentation, "pending: ", Role::Annotation);
            push_projected_value(presentation, pending);
        }
        if let Disclosure::Known(Some(origin)) = &row.origin {
            push_role(presentation, "; ", Role::Annotation);
            push_role(presentation, "next-lower origin: ", Role::Annotation);
            push_projected_value(presentation, origin);
        }
    }
    push_role(presentation, ")", Role::Annotation);
}

fn render_default(presentation: &mut Presentation, default: &Disclosure<Option<SafeDisplayValue>>) {
    match default {
        Disclosure::Known(Some(value)) => push_projected_value(presentation, value),
        Disclosure::Known(None) => push_role(presentation, "none", Role::Marker),
        Disclosure::Withheld => push_role(presentation, WITHHELD_VALUE, Role::Marker),
    }
}

fn render_quoted_sections(
    presentation: &mut Presentation,
    row: &PresentationRow,
    include_effective: bool,
) -> bool {
    let mut views: Vec<(String, String, &SafeDisplayValue)> = Vec::new();
    if let Disclosure::Known(value) = &row.effective {
        if has_quoted_sections(value) {
            views.push((
                view_label("effective", Some(&row.source)),
                nested_view_label("effective", Some(&row.source)),
                value,
            ));
        }
    }
    if let Disclosure::Known(Some(value)) = &row.default {
        if has_quoted_sections(value) {
            views.push((
                view_label("default", None),
                nested_view_label("default", None),
                value,
            ));
        }
    }
    if include_effective {
        if let Disclosure::Known(Some(value)) = &row.pending {
            if has_quoted_sections(value) {
                views.push((
                    view_label("pending", Some(&row.pending_source)),
                    nested_view_label("pending", Some(&row.pending_source)),
                    value,
                ));
            }
        }
        if let Disclosure::Known(Some(value)) = &row.origin {
            if has_quoted_sections(value) {
                views.push((
                    view_label("origin", Some(&row.origin_source)),
                    nested_view_label("origin", Some(&row.origin_source)),
                    value,
                ));
            }
        }
    }
    if views.is_empty() {
        return false;
    }
    push_static(presentation, "\n\n");
    let base_path: Vec<String> = row
        .key
        .path()
        .segments()
        .iter()
        .map(|segment| (*segment).to_string())
        .collect();
    let mut emitted = false;
    for (label, nested_label, value) in views {
        let mut path = base_path.clone();
        render_view_value(
            presentation,
            &mut path,
            &label,
            &nested_label,
            value,
            1,
            &mut emitted,
        );
    }
    true
}

fn view_label(view: &str, source: Option<&Disclosure<SourceFlags>>) -> String {
    match source {
        Some(Disclosure::Known(flags)) => format!("({view}: {})", source_flags_text(*flags)),
        _ => format!("({view})"),
    }
}

fn nested_view_label(view: &str, source: Option<&Disclosure<SourceFlags>>) -> String {
    match source {
        Some(Disclosure::Known(flags)) if single_contributing_layer(*flags) => {
            format!("({view}: {})", source_flags_text(*flags))
        }
        _ => format!("({view})"),
    }
}

fn single_contributing_layer(flags: SourceFlags) -> bool {
    [
        flags.built_in_default,
        flags.preset_default,
        flags.file,
        flags.preset_override,
        flags.environment_override,
        flags.extension_override,
        flags.temporary_overlay,
        flags.project_shared_file,
        flags.project_shared_extension,
        flags.project_shared_temporary_overlay,
        flags.project_local_file,
        flags.project_local_extension,
        flags.project_local_temporary_overlay,
    ]
    .into_iter()
    .filter(|present| *present)
    .count()
        == 1
}

fn has_quoted_sections(value: &SafeDisplayValue) -> bool {
    value.table_entries().is_some() || is_table_array(value)
}

fn is_table_array(value: &SafeDisplayValue) -> bool {
    value.table_entries().is_none()
        && value.array_items().is_some_and(|items| {
            !items.is_empty() && items.iter().all(|item| item.table_entries().is_some())
        })
}

fn push_projected_value(presentation: &mut Presentation, value: &SafeDisplayValue) {
    if value.table_entries().is_some() {
        push_role(presentation, TABLE_MARKER, Role::Marker);
    } else if is_table_array(value) {
        push_role(presentation, TABLE_ARRAY_MARKER, Role::Marker);
    } else {
        push_value(presentation, value);
    }
}

fn render_view_value(
    presentation: &mut Presentation,
    path: &mut Vec<String>,
    label: &str,
    nested_label: &str,
    value: &SafeDisplayValue,
    depth: usize,
    emitted: &mut bool,
) {
    if let Some(entries) = value.table_entries() {
        emit_section_gap(presentation, emitted, depth);
        push_quoted_section_header(presentation, depth, false, path, label);
        render_table_entries(presentation, path, nested_label, entries, depth, emitted);
        return;
    }
    let Some(items) = value.array_items() else {
        return;
    };
    if !is_table_array(value) {
        return;
    }
    for item in items {
        let Some(entries) = item.table_entries() else {
            continue;
        };
        emit_section_gap(presentation, emitted, depth);
        push_quoted_section_header(presentation, depth, true, path, label);
        render_table_entries(presentation, path, nested_label, entries, depth, emitted);
    }
}

fn render_table_entries(
    presentation: &mut Presentation,
    path: &mut Vec<String>,
    nested_label: &str,
    entries: &[(String, SafeDisplayValue)],
    depth: usize,
    emitted: &mut bool,
) {
    let mut children: Vec<(&str, &SafeDisplayValue)> = Vec::new();
    for (key, child) in entries {
        push_static(presentation, "\n");
        push_quote_prefix(presentation, depth);
        let key_text = display_path([key.as_str()]);
        push_role(presentation, &key_text, Role::Key);
        push_role(presentation, " = ", Role::Delimiter);
        push_projected_value(presentation, child);
        if has_quoted_sections(child) {
            children.push((key.as_str(), child));
        }
    }
    for (key, child) in children {
        path.push(key.to_string());
        render_view_value(
            presentation,
            path,
            nested_label,
            nested_label,
            child,
            depth + 1,
            emitted,
        );
        path.pop();
    }
}

fn emit_section_gap(presentation: &mut Presentation, emitted: &mut bool, depth: usize) {
    if *emitted {
        push_static(presentation, "\n");
        push_quote_prefix(presentation, depth.saturating_sub(1));
        push_static(presentation, "\n");
    }
    *emitted = true;
}

fn push_quoted_section_header(
    presentation: &mut Presentation,
    depth: usize,
    table_array: bool,
    path: &[String],
    label: &str,
) {
    push_quote_prefix(presentation, depth);
    let joined = display_path(path.iter().map(String::as_str));
    let header = if table_array {
        format!("[[{joined}]]")
    } else {
        format!("[{joined}]")
    };
    push_role(presentation, &header, Role::Heading);
    push_static(presentation, " ");
    push_role(presentation, label, Role::Annotation);
}

fn push_quote_prefix(presentation: &mut Presentation, depth: usize) {
    for _ in 0..depth {
        push_static(presentation, "> ");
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
    let mut leaves: BTreeMap<&[ProtectedPathSegment], Vec<&str>> = BTreeMap::new();
    let mut subtrees: Vec<&[ProtectedPathSegment]> = Vec::new();
    for entry in protected {
        let segments = entry.path.segments();
        if entry.subtree {
            if !segments.is_empty() {
                subtrees.push(segments);
            }
        } else if let Some((ProtectedPathSegment::Key(key), parent)) = segments.split_last() {
            leaves.entry(parent).or_default().push(key.as_str());
        } else if !segments.is_empty() {
            subtrees.push(segments);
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
        push_protected_section_header(presentation, parent);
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
        push_protected_section_header(presentation, subtree);
        push_static(presentation, "\n");
        push_role(presentation, HIDDEN_VALUE, Role::Marker);
        started = true;
    }
}

fn push_protected_section_header(presentation: &mut Presentation, segments: &[ProtectedPathSegment]) {
    let Some(last_array) = segments
        .iter()
        .rposition(|segment| matches!(segment, ProtectedPathSegment::Array))
    else {
        let header = format!(
            "[{}]",
            display_path(segments.iter().filter_map(protected_key))
        );
        push_role(presentation, &header, Role::Heading);
        return;
    };
    let keys_before: Vec<&str> = segments[..last_array]
        .iter()
        .filter_map(protected_key)
        .collect();
    let keys_after: Vec<&str> = segments[last_array + 1..]
        .iter()
        .filter_map(protected_key)
        .collect();
    let header = if keys_after.is_empty() {
        format!("[[{}]]", display_path(keys_before))
    } else {
        let keys: Vec<&str> = keys_before.into_iter().chain(keys_after).collect();
        format!("[{}]", display_path(keys))
    };
    push_role(presentation, &header, Role::Heading);
}

fn protected_key(segment: &ProtectedPathSegment) -> Option<&str> {
    match segment {
        ProtectedPathSegment::Key(key) => Some(key.as_str()),
        ProtectedPathSegment::Array => None,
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

fn no_filter_match_output() -> Rendered {
    Rendered::message(NO_FILTER_MATCH, Role::Notice, false)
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

fn append_diagnostic(presentation: &mut Presentation, diagnostic: &ConfigDiagnostic) {
    push_static(presentation, "\n");
    push_role(presentation, "Diagnostic:", Role::Label);
    push_static(presentation, " ");
    push_role(presentation, &diagnostic.to_string(), Role::Notice);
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

async fn show_owner_defaults(scope: &Scope, path: Option<&str>, filters: ShowFilters) -> Rendered {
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
    if filters.is_filtered() {
        let rows: Vec<&PresentationRow> = rows
            .iter()
            .filter(|row| filters.matches(row))
            .collect();
        if rows.is_empty() {
            return no_filter_match_output();
        }
        return render_show_rows(rows, &[], false, path_supplied);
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
        (source.project_shared_file, "project-shared-file"),
        (source.project_shared_extension, "project-shared-extension"),
        (source.project_shared_temporary_overlay, "project-shared-temporary-overlay"),
        (source.project_local_file, "project-local-file"),
        (source.project_local_extension, "project-local-extension"),
        (source.project_local_temporary_overlay, "project-local-temporary-overlay"),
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
            pending_source: Disclosure::Withheld,
            origin_source: Disclosure::Withheld,
            source: Disclosure::Known(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
            effective_origin: Disclosure::Known(EffectiveOrigin::Global),
        }
    }

    #[test]
    fn workspace_project_layer_labels_and_single_layer_detection() {
        let mixed_projects = SourceFlags {
            project_shared_file: true,
            project_local_extension: true,
            ..SourceFlags::default()
        };
        assert!(!single_contributing_layer(mixed_projects));
        assert_eq!(
            source_flags_text(mixed_projects),
            "project-shared-file, project-local-extension"
        );
        for (flags, label) in [
            (
                SourceFlags { project_shared_file: true, ..SourceFlags::default() },
                "project-shared-file",
            ),
            (
                SourceFlags { project_shared_extension: true, ..SourceFlags::default() },
                "project-shared-extension",
            ),
            (
                SourceFlags { project_local_file: true, ..SourceFlags::default() },
                "project-local-file",
            ),
            (
                SourceFlags { project_local_extension: true, ..SourceFlags::default() },
                "project-local-extension",
            ),
        ] {
            assert!(single_contributing_layer(flags));
            assert_eq!(source_flags_text(flags), label);
        }
        assert_eq!(
            source_flags_text(SourceFlags {
                file: true,
                project_shared_file: true,
                ..SourceFlags::default()
            }),
            "file, project-shared-file"
        );
    }

    #[test]
    fn project_temporary_overlay_labels_and_single_layer_detection() {
        for (flags, label) in [
            (
                SourceFlags { project_shared_temporary_overlay: true, ..SourceFlags::default() },
                "project-shared-temporary-overlay",
            ),
            (
                SourceFlags { project_local_temporary_overlay: true, ..SourceFlags::default() },
                "project-local-temporary-overlay",
            ),
        ] {
            assert!(single_contributing_layer(flags));
            assert_eq!(source_flags_text(flags), label);
            assert!(!flags.temporary_overlay);
        }
        assert_eq!(
            source_flags_text(SourceFlags {
                temporary_overlay: true,
                project_shared_temporary_overlay: true,
                ..SourceFlags::default()
            }),
            "temporary overlay, project-shared-temporary-overlay"
        );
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
            "(default: \"default prompt\"; apply: immediate; source: built-in default, extension override; effective origin: global)"
        ));
        assert_eq!(
            inspection.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
        assert!(inspection.presentation.quote_blocks);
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
        assert!(!status.presentation.quote_blocks);
    }

    #[test]
    fn protected_rows_are_separate_and_mask_values_and_subtrees() {
        let protected = vec![
            ProtectedEntry::new(
                [
                    ProtectedPathSegment::Key("agent".to_string()),
                    ProtectedPathSegment::Key("system_prompt".to_string()),
                ],
                false,
            ),
            ProtectedEntry::new(
                [
                    ProtectedPathSegment::Key("agent".to_string()),
                    ProtectedPathSegment::Key("token".to_string()),
                ],
                false,
            ),
            ProtectedEntry::new(
                [ProtectedPathSegment::Key("providers".to_string())],
                true,
            ),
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
    fn protected_paths_escape_keys_keep_array_boundaries_and_mask_values() {
        let protected = vec![
            ProtectedEntry::new(
                [ProtectedPathSegment::Key("root_secret".to_string())],
                false,
            ),
            ProtectedEntry::new(
                [
                    ProtectedPathSegment::Key("providers".to_string()),
                    ProtectedPathSegment::Key("a.b".to_string()),
                ],
                false,
            ),
            ProtectedEntry::new(
                [
                    ProtectedPathSegment::Key("frontend".to_string()),
                    ProtectedPathSegment::Key("daemon".to_string()),
                    ProtectedPathSegment::Key("schedules".to_string()),
                    ProtectedPathSegment::Array,
                    ProtectedPathSegment::Key("extra".to_string()),
                ],
                false,
            ),
            ProtectedEntry::new(
                [
                    ProtectedPathSegment::Key("vault".to_string()),
                    ProtectedPathSegment::Key("secret".to_string()),
                ],
                true,
            ),
        ];
        let rendered = render_show(&[], &protected, false, false);
        assert!(rendered.presentation.quote_blocks);
        let text = rendered.presentation.plain_text();
        assert_eq!(
            text,
            r#"Protected settings:

root_secret = <hidden>

[[frontend.daemon.schedules]]
extra = <hidden>

[providers]
"a.b" = <hidden>

[vault.secret]
<hidden>"#
        );
        assert!(!text.contains('0'));
        assert!(!text.contains("<withheld>"));
    }

    #[test]
    fn save_preview_lists_all_staged_and_masked_paths() {
        let staged = vec![
            ConfigPath::new(["frontend", "theme"]).unwrap(),
            ConfigPath::new(["providers", "token"]).unwrap(),
        ];
        let masked = vec![ConfigPath::new(["providers", "token"]).unwrap()];
        let preview = save_confirmation(&[SaveWarning::MaskedEntry], &staged, &masked, None);
        let text = preview.presentation.plain_text();
        assert!(text.contains("Staged paths:\n  - frontend.theme\n  - providers.token"));
        assert!(text.contains("Masked paths:\n  - providers.token"));
        assert!(!text.contains("confirmation token"));
        assert_eq!(
            preview.presentation.target,
            rcode_protocol::PresentationTarget::Popup
        );
        assert!(!preview.presentation.quote_blocks);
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
                nested: None,
                effective_origin: Disclosure::Withheld,
            },
            true,
            Some(&canonical),
            ShowFilters::default(),
        );
        let withheld = render_inspection(
            &Inspection {
                rows: Vec::new(),
                protected: Vec::new(),
                unavailable: Some(InspectionUnavailable::Withheld),
                nested: None,
                effective_origin: Disclosure::Withheld,
            },
            true,
            Some(&canonical),
            ShowFilters::default(),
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
                nested: None,
                effective_origin: Disclosure::Withheld,
            },
            true,
            None,
            ShowFilters::default(),
        );
        assert!(!missing_field.presentation.plain_text().contains("Field:"));
    }

    #[test]
    fn nested_inspection_renders_only_released_effective_member() {
        // Spec: CCM-API-01/02.
        let inspection = Inspection {
            rows: Vec::new(),
            protected: Vec::new(),
            unavailable: None,
            nested: Some(NestedMemberInspection {
                path: ConfigPath::new(["providers", "é.key", "settings"]).unwrap(),
                ancestor: PresentationKey::new("provider", FieldPath::new(&["providers"])),
                value: SafeDisplayValue::inline_table(vec![
                    ("safe".to_string(), SafeDisplayValue::string("value{test}")),
                ]),
            }),
            effective_origin: Disclosure::Withheld,
        };
        let result = render_inspection(&inspection, true, None, ShowFilters::default());
        let text = result.presentation.plain_text();
        assert!(result.presentation.quote_blocks);
        assert!(text.contains("[providers.\"é.key\"]"));
        assert!(text.contains("settings = <table>"));
        assert!(text.contains("[providers.\"é.key\".settings] (effective)"));
        assert!(text.contains("safe = \"value{test}\""));
        assert!(!text.contains("default:"));
        assert!(!text.contains("source:"));
        assert!(!text.contains("Protected settings"));
    }

    #[test]
    fn nested_inspection_table_array_has_only_effective_labels() {
        // Spec: CCM-API-02.
        let inspection = Inspection {
            rows: Vec::new(),
            protected: Vec::new(),
            unavailable: None,
            nested: Some(NestedMemberInspection {
                path: ConfigPath::new(["section", "servers"]).unwrap(),
                ancestor: PresentationKey::new("section", FieldPath::new(&["section"])),
                value: SafeDisplayValue::array(vec![
                    SafeDisplayValue::inline_table(vec![
                        ("host".to_string(), SafeDisplayValue::string("a\u{001b}b")),
                    ]),
                    SafeDisplayValue::inline_table(vec![
                        ("host".to_string(), SafeDisplayValue::string("second")),
                    ]),
                ]),
            }),
            effective_origin: Disclosure::Withheld,
        };
        let rendered = render_inspection(&inspection, true, None, ShowFilters::default());
        let text = rendered.presentation.plain_text();
        assert!(text.contains("servers = <array of tables>"));
        assert_eq!(text.matches("[[section.servers]] (effective)").count(), 2);
        assert!(!text.contains('\u{001b}'));
        assert!(!text.contains("source:"));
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

        let diagnostic = ConfigDiagnostic::new(
            "llm_providers",
            "default_model",
            "model_format",
            "use a provider/model:level target",
        )
        .with_stable_ids(["llm_providers.default_model".to_string()]);
        let rejected = editor_error(
            &EditorError::ValidationRejected(diagnostic),
            EditorAction::Set,
            Some("providers.openai.default_model"),
        );
        let text = rejected.presentation.plain_text();
        assert!(text.contains("Diagnostic: llm_providers.default_model: use a provider/model:level target (ids: llm_providers.default_model)"));
        assert!(text.contains("Field: providers.openai.default_model"));
        assert!(rejected
            .presentation
            .template
            .contains("llm_providers.default_model"));
    }

    #[test]
    fn tables_and_table_arrays_render_quoted_sections_with_proven_view_sources() {
        let mut table_row = row("unused");
        let nested = SafeDisplayValue::inline_table(vec![
            ("size".to_string(), SafeDisplayValue::integer(2)),
            (
                "flags".to_string(),
                SafeDisplayValue::array(vec![
                    SafeDisplayValue::boolean(true),
                    SafeDisplayValue::string("x"),
                ]),
            ),
        ]);
        let servers = SafeDisplayValue::array(vec![
            SafeDisplayValue::inline_table(vec![(
                "host".to_string(),
                SafeDisplayValue::string("a"),
            )]),
            SafeDisplayValue::inline_table(vec![(
                "host".to_string(),
                SafeDisplayValue::string("b"),
            )]),
        ]);
        table_row.default = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "color".to_string(),
            SafeDisplayValue::string("blue"),
        )])));
        table_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![
            ("color".to_string(), SafeDisplayValue::string("red")),
            ("nested".to_string(), nested),
            (
                "items".to_string(),
                SafeDisplayValue::array(vec![
                    SafeDisplayValue::string("a"),
                    SafeDisplayValue::integer(1),
                ]),
            ),
            ("servers".to_string(), servers),
        ]));
        table_row.pending = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "color".to_string(),
            SafeDisplayValue::string("green"),
        )])));
        table_row.pending_source = Disclosure::Known(SourceFlags {
            temporary_overlay: true,
            ..SourceFlags::default()
        });
        table_row.origin = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "color".to_string(),
            SafeDisplayValue::string("black"),
        )])));
        table_row.origin_source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        table_row.source = Disclosure::Known(SourceFlags {
            file: true,
            environment_override: true,
            ..SourceFlags::default()
        });

        let rendered = render_show(&[table_row], &[], true, false);
        assert!(rendered.presentation.quote_blocks);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[frontend]
"theme.{red}" = <table> (default: <table>; apply: immediate; source: file, environment override; effective origin: global; pending: <table>; next-lower origin: <table>)

> [frontend."theme.{red}"] (effective: file, environment override)
> color = "red"
> nested = <table>
> items = ["a", 1]
> servers = <array of tables>
> 
> > [frontend."theme.{red}".nested] (effective)
> > size = 2
> > flags = [true, "x"]
> 
> > [[frontend."theme.{red}".servers]] (effective)
> > host = "a"
> 
> > [[frontend."theme.{red}".servers]] (effective)
> > host = "b"

> [frontend."theme.{red}"] (default)
> color = "blue"

> [frontend."theme.{red}"] (pending: temporary overlay)
> color = "green"

> [frontend."theme.{red}"] (origin: file)
> color = "black""#
        );
        let template = &rendered.presentation.template;
        assert!(template.contains("{#6FCF97}"));
        assert!(template.contains("{#FFB86C}"));
        assert!(template.contains("{#B77CFF}"));
        assert!(template.contains("{#C4A7FF}{bold}"));
        assert!(template.contains("{{red}}"));
    }

    #[test]
    fn nested_map_tables_and_table_arrays_increment_quote_depth() {
        let mut table_row = row("unused");
        table_row.key = PresentationKey::new(
            "providers",
            FieldPath::new(&["llm_providers", "providers"]),
        );
        table_row.default = Disclosure::Known(None);
        table_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![(
            "preset-primary".to_string(),
            SafeDisplayValue::inline_table(vec![
                (
                    "kind".to_string(),
                    SafeDisplayValue::string("openai_compat"),
                ),
                (
                    "prompt_cache".to_string(),
                    SafeDisplayValue::inline_table(vec![(
                        "explicit_writes".to_string(),
                        SafeDisplayValue::boolean(true),
                    )]),
                ),
                (
                    "models".to_string(),
                    SafeDisplayValue::array(vec![SafeDisplayValue::inline_table(vec![(
                        "id".to_string(),
                        SafeDisplayValue::string("gpt-4o-mini"),
                    )])]),
                ),
            ]),
        )]));
        table_row.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });

        let rendered = render_show(&[table_row], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[llm_providers]
providers = <table> (default: none; apply: immediate; source: file; effective origin: global)

> [llm_providers.providers] (effective: file)
> preset-primary = <table>
> 
> > [llm_providers.providers.preset-primary] (effective: file)
> > kind = "openai_compat"
> > prompt_cache = <table>
> > models = <array of tables>
> > 
> > > [llm_providers.providers.preset-primary.prompt_cache] (effective: file)
> > > explicit_writes = true
> > 
> > > [[llm_providers.providers.preset-primary.models]] (effective: file)
> > > id = "gpt-4o-mini""#
        );
    }

    #[test]
    fn quoted_section_gaps_keep_only_shared_ancestor_quotes() {
        let mut table_row = row("unused");
        table_row.key = PresentationKey::new("root", FieldPath::new(&["section", "root"]));
        table_row.default = Disclosure::Known(None);
        table_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![
            (
                "alpha".to_string(),
                SafeDisplayValue::inline_table(vec![
                    (
                        "one".to_string(),
                        SafeDisplayValue::inline_table(vec![(
                            "deep".to_string(),
                            SafeDisplayValue::inline_table(vec![(
                                "value".to_string(),
                                SafeDisplayValue::integer(1),
                            )]),
                        )]),
                    ),
                    (
                        "two".to_string(),
                        SafeDisplayValue::inline_table(vec![(
                            "value".to_string(),
                            SafeDisplayValue::integer(2),
                        )]),
                    ),
                ]),
            ),
            (
                "beta".to_string(),
                SafeDisplayValue::inline_table(vec![(
                    "value".to_string(),
                    SafeDisplayValue::integer(3),
                )]),
            ),
        ]));
        table_row.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        let rendered = render_show(&[table_row], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[section]
root = <table> (default: none; apply: immediate; source: file; effective origin: global)

> [section.root] (effective: file)
> alpha = <table>
> beta = <table>
> 
> > [section.root.alpha] (effective: file)
> > one = <table>
> > two = <table>
> > 
> > > [section.root.alpha.one] (effective: file)
> > > deep = <table>
> > > 
> > > > [section.root.alpha.one.deep] (effective: file)
> > > > value = 1
> > 
> > > [section.root.alpha.two] (effective: file)
> > > value = 2
> 
> > [section.root.beta] (effective: file)
> > value = 3"#
        );

        let mut array_row = row("unused");
        array_row.key = PresentationKey::new("root", FieldPath::new(&["section", "root"]));
        array_row.default = Disclosure::Known(None);
        array_row.effective = Disclosure::Known(SafeDisplayValue::array(vec![
            SafeDisplayValue::inline_table(vec![(
                "id".to_string(),
                SafeDisplayValue::string("a"),
            )]),
            SafeDisplayValue::inline_table(vec![(
                "id".to_string(),
                SafeDisplayValue::string("b"),
            )]),
        ]));
        array_row.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        let rendered = render_show(&[array_row], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[section]
root = <array of tables> (default: none; apply: immediate; source: file; effective origin: global)

> [[section.root]] (effective: file)
> id = "a"

> [[section.root]] (effective: file)
> id = "b""#
        );

        let mut array_child_row = row("unused");
        array_child_row.key = PresentationKey::new("root", FieldPath::new(&["section", "root"]));
        array_child_row.default = Disclosure::Known(None);
        array_child_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![(
            "servers".to_string(),
            SafeDisplayValue::array(vec![
                SafeDisplayValue::inline_table(vec![(
                    "config".to_string(),
                    SafeDisplayValue::inline_table(vec![(
                        "value".to_string(),
                        SafeDisplayValue::integer(1),
                    )]),
                )]),
                SafeDisplayValue::inline_table(vec![(
                    "id".to_string(),
                    SafeDisplayValue::string("b"),
                )]),
            ]),
        )]));
        array_child_row.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        let rendered = render_show(&[array_child_row], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[section]
root = <table> (default: none; apply: immediate; source: file; effective origin: global)

> [section.root] (effective: file)
> servers = <array of tables>
> 
> > [[section.root.servers]] (effective: file)
> > config = <table>
> > 
> > > [section.root.servers.config] (effective: file)
> > > value = 1
> 
> > [[section.root.servers]] (effective: file)
> > id = "b""#
        );
    }

    #[test]
    fn empty_collections_and_missing_views_do_not_invent_elements() {
        let mut empty_table = row("unused");
        empty_table.default = Disclosure::Known(None);
        empty_table.effective = Disclosure::Known(SafeDisplayValue::inline_table(Vec::new()));
        empty_table.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        let rendered = render_show(&[empty_table], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[frontend]
"theme.{red}" = <table> (default: none; apply: immediate; source: file; effective origin: global)

> [frontend."theme.{red}"] (effective: file)"#
        );

        let mut empty_array = row("unused");
        empty_array.default =
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())));
        empty_array.effective =
            Disclosure::Known(SafeDisplayValue::array(Vec::new()));
        let rendered = render_show(&[empty_array], &[], true, false);
        let text = rendered.presentation.plain_text();
        assert_eq!(
            text,
            r#"Safe configuration settings:

[frontend]
"theme.{red}" = [] (default: []; apply: immediate; source: built-in default; effective origin: global)"#
        );
        assert!(!text.contains("> "));

        let mut default_only = row("unused");
        default_only.effective = Disclosure::Withheld;
        default_only.apply = Disclosure::Withheld;
        default_only.source = Disclosure::Withheld;
        default_only.default = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "a".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "b".to_string(),
                SafeDisplayValue::string("x"),
            )]),
        )])));
        let rendered = render_show(&[default_only], &[], false, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[frontend]
"theme.{red}" = <withheld> (default: <table>; apply: <withheld>; source: <withheld>)

> [frontend."theme.{red}"] (default)
> a = <table>
> 
> > [frontend."theme.{red}".a] (default)
> > b = "x""#
        );
    }

    #[test]
    fn single_layer_view_sources_propagate_to_nested_headings() {
        let mut table_row = row("unused");
        table_row.default = Disclosure::Known(None);
        table_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![(
            "child".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "a".to_string(),
                SafeDisplayValue::string("x"),
            )]),
        )]));
        table_row.source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        table_row.pending = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "child".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "a".to_string(),
                SafeDisplayValue::string("y"),
            )]),
        )])));
        table_row.pending_source = Disclosure::Known(SourceFlags {
            temporary_overlay: true,
            ..SourceFlags::default()
        });
        table_row.origin = Disclosure::Known(Some(SafeDisplayValue::inline_table(vec![(
            "child".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "a".to_string(),
                SafeDisplayValue::string("z"),
            )]),
        )])));
        table_row.origin_source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });

        let rendered = render_show(&[table_row], &[], true, false);
        assert_eq!(
            rendered.presentation.plain_text(),
            r#"Safe configuration settings:

[frontend]
"theme.{red}" = <table> (default: none; apply: immediate; source: file; effective origin: global; pending: <table>; next-lower origin: <table>)

> [frontend."theme.{red}"] (effective: file)
> child = <table>
> 
> > [frontend."theme.{red}".child] (effective: file)
> > a = "x"

> [frontend."theme.{red}"] (pending: temporary overlay)
> child = <table>
> 
> > [frontend."theme.{red}".child] (pending: temporary overlay)
> > a = "y"

> [frontend."theme.{red}"] (origin: file)
> child = <table>
> 
> > [frontend."theme.{red}".child] (origin: file)
> > a = "z""#
        );
    }

    #[test]
    fn quoted_sections_escape_paths_and_never_inherit_mixed_source_flags() {
        let mut table_row = row("unused");
        table_row.effective = Disclosure::Known(SafeDisplayValue::inline_table(vec![(
            "line\n\u{001b}[2J".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "key.with.dot".to_string(),
                SafeDisplayValue::string("{bold}\u{001b}[31m\u{2028}"),
            )]),
        )]));
        table_row.source = Disclosure::Known(SourceFlags {
            file: true,
            environment_override: true,
            ..SourceFlags::default()
        });
        let rendered = render_show(&[table_row], &[], true, false);
        let text = rendered.presentation.plain_text();
        assert!(!text.contains('\u{001b}'));
        assert!(!text.contains('\u{2028}'));
        assert!(text.contains("> \"line\\n\\u001B[2J\" = <table>"));
        assert!(text.contains(
            "> > [frontend.\"theme.{red}\".\"line\\n\\u001B[2J\"] (effective)"
        ));
        assert!(text.contains(
            "> > \"key.with.dot\" = \"{bold}\\u001B[31m\\u2028\""
        ));
        assert!(!text.contains(
            "> > [frontend.\"theme.{red}\".\"line\\n\\u001B[2J\"] (effective:"
        ));
        assert!(rendered.presentation.template.contains("{{bold}}"));
    }

    #[test]
    fn filtered_show_matches_sources_apply_variants_and_presence_tri_state() {
        let mut multi = row("multi");
        multi.key = PresentationKey::new("multi", FieldPath::new(&["test", "multi"]));
        multi.source = Disclosure::Known(SourceFlags {
            built_in_default: true,
            file: true,
            ..SourceFlags::default()
        });
        multi.pending = Disclosure::Known(Some(SafeDisplayValue::boolean(false)));
        multi.origin = Disclosure::Known(None);
        multi.default = Disclosure::Known(Some(SafeDisplayValue::boolean(false)));

        let mut overlay = row("overlay");
        overlay.key = PresentationKey::new("overlay", FieldPath::new(&["test", "overlay"]));
        overlay.source = Disclosure::Known(SourceFlags {
            temporary_overlay: true,
            ..SourceFlags::default()
        });
        overlay.pending_source = Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        });
        overlay.origin_source = Disclosure::Known(SourceFlags {
            built_in_default: true,
            ..SourceFlags::default()
        });
        overlay.apply = Disclosure::Known(ApplyTiming::OwnerDefined("alpha"));
        overlay.pending = Disclosure::Known(None);
        overlay.origin = Disclosure::Known(Some(SafeDisplayValue::string("prior")));
        overlay.default = Disclosure::Known(None);

        let mut withheld = row("withheld");
        withheld.key = PresentationKey::new("withheld", FieldPath::new(&["test", "withheld"]));
        withheld.source = Disclosure::Known(SourceFlags {
            environment_override: true,
            ..SourceFlags::default()
        });
        withheld.apply = Disclosure::Known(ApplyTiming::OwnerDefined("beta"));
        withheld.pending = Disclosure::Withheld;
        withheld.origin = Disclosure::Withheld;
        withheld.default = Disclosure::Withheld;

        let mut next_turn = row("next_turn");
        next_turn.key = PresentationKey::new("next_turn", FieldPath::new(&["test", "next_turn"]));
        next_turn.source = Disclosure::Known(SourceFlags {
            preset_override: true,
            ..SourceFlags::default()
        });
        next_turn.apply = Disclosure::Known(ApplyTiming::NextTurn);
        next_turn.pending = Disclosure::Known(Some(SafeDisplayValue::string("pending")));
        next_turn.origin = Disclosure::Known(None);
        next_turn.default = Disclosure::Known(Some(SafeDisplayValue::string("default")));

        let rows = [multi, overlay, withheld, next_turn];
        let keys_for = |filters: ShowFilters| -> Vec<&'static str> {
            rows.iter()
                .filter(|row| filters.matches(row))
                .map(|row| row.key.name())
                .collect()
        };
        let source = |value| ShowFilters {
            source: Some(SourceFilter::parse(value).expect("source choice")),
            ..ShowFilters::default()
        };
        let apply = |value| ShowFilters {
            apply: Some(ApplyFilter::parse(value).expect("apply choice")),
            ..ShowFilters::default()
        };

        assert_eq!(keys_for(ShowFilters::default()), vec!["multi", "overlay", "withheld", "next_turn"]);
        assert_eq!(keys_for(source("file")), vec!["multi"]);
        assert_eq!(keys_for(source("built-in-default")), vec!["multi"]);
        assert_eq!(keys_for(source("temporary-overlay")), vec!["overlay"]);
        assert_eq!(keys_for(source("environment-override")), vec!["withheld"]);
        assert_eq!(keys_for(source("preset-override")), vec!["next_turn"]);
        assert!(SourceFilter::parse("session-override").is_none());
        assert!(SourceFilter::parse("agent-override").is_none());
        assert_eq!(keys_for(apply("immediate")), vec!["multi"]);
        assert_eq!(keys_for(apply("owner-defined")), vec!["overlay", "withheld"]);
        assert_eq!(keys_for(apply("next-turn")), vec!["next_turn"]);
        assert!(keys_for(apply("restart")).is_empty());
        assert_eq!(
            keys_for(ShowFilters { pending: Some(true), ..ShowFilters::default() }),
            vec!["multi", "next_turn"]
        );
        assert_eq!(
            keys_for(ShowFilters { pending: Some(false), ..ShowFilters::default() }),
            vec!["overlay"]
        );
        assert_eq!(
            keys_for(ShowFilters { origin: Some(true), ..ShowFilters::default() }),
            vec!["overlay"]
        );
        assert_eq!(
            keys_for(ShowFilters { origin: Some(false), ..ShowFilters::default() }),
            vec!["multi", "next_turn"]
        );
        assert_eq!(
            keys_for(ShowFilters { default: Some(true), ..ShowFilters::default() }),
            vec!["multi", "next_turn"]
        );
        assert_eq!(
            keys_for(ShowFilters { default: Some(false), ..ShowFilters::default() }),
            vec!["overlay"]
        );
        assert_eq!(
            keys_for(ShowFilters {
                source: Some(SourceFilter::File),
                pending: Some(true),
                ..ShowFilters::default()
            }),
            vec!["multi"]
        );
        assert_eq!(
            keys_for(ShowFilters {
                apply: Some(ApplyFilter::OwnerDefined),
                default: Some(false),
                ..ShowFilters::default()
            }),
            vec!["overlay"]
        );
        assert!(keys_for(ShowFilters {
            apply: Some(ApplyFilter::OwnerDefined),
            default: Some(true),
            ..ShowFilters::default()
        })
        .is_empty());
        assert!(!ShowFilters::default().is_filtered());
        assert!(source("file").is_filtered());
    }

    #[test]
    fn w10_project_source_filters_match_exact_triples_and_labels() {
        use rcode_config_contract::SourceFlags;
        let shared_cases = [
            (SourceFlags { project_shared_file: true, ..SourceFlags::default() }, "project-shared-file"),
            (SourceFlags { project_shared_extension: true, ..SourceFlags::default() }, "project-shared-extension"),
            (SourceFlags { project_shared_temporary_overlay: true, ..SourceFlags::default() }, "project-shared-temporary-overlay"),
        ];
        let local_cases = [
            (SourceFlags { project_local_file: true, ..SourceFlags::default() }, "project-local-file"),
            (SourceFlags { project_local_extension: true, ..SourceFlags::default() }, "project-local-extension"),
            (SourceFlags { project_local_temporary_overlay: true, ..SourceFlags::default() }, "project-local-temporary-overlay"),
        ];
        let shared_filter = SourceFilter::parse("project-shared").unwrap();
        let local_filter = SourceFilter::parse("project-local").unwrap();
        assert!(SourceFilter::parse("session-override").is_none());
        assert!(SourceFilter::parse("agent-override").is_none());
        for (flags, label) in shared_cases {
            assert!(shared_filter.matches(flags));
            assert!(!local_filter.matches(flags));
            assert!(single_contributing_layer(flags));
            assert_eq!(source_flags_text(flags), label);
        }
        for (flags, label) in local_cases {
            assert!(local_filter.matches(flags));
            assert!(!shared_filter.matches(flags));
            assert!(single_contributing_layer(flags));
            assert_eq!(source_flags_text(flags), label);
        }
        assert!(!shared_filter.matches(SourceFlags { temporary_overlay: true, ..SourceFlags::default() }));
        assert!(!local_filter.matches(SourceFlags { file: true, ..SourceFlags::default() }));

        let mut auxiliary_only = row("aux");
        auxiliary_only.source = Disclosure::Known(SourceFlags::default());
        auxiliary_only.pending_source = Disclosure::Known(SourceFlags {
            project_shared_file: true,
            ..SourceFlags::default()
        });
        auxiliary_only.origin_source = Disclosure::Known(SourceFlags {
            project_local_file: true,
            ..SourceFlags::default()
        });
        assert!(!ShowFilters { source: Some(shared_filter), ..ShowFilters::default() }.matches(&auxiliary_only));
        assert!(!ShowFilters { source: Some(local_filter), ..ShowFilters::default() }.matches(&auxiliary_only));
    }

    #[test]
    fn w10_effective_origin_filter_and_labels_differ_from_next_lower_origin() {
        let parse_filters = |input: &str| {
            let spec = rcode_command_contract::config_command_spec();
            let parsed = rcode_protocol::parse_command(input, std::slice::from_ref(&spec))
                .expect("valid strict show invocation");
            ShowFilters::from_invocation(&parsed).expect("supported show filters")
        };
        let workspace_filter = parse_filters(
            "/config show --scope workspace --source project-shared --effective-origin workspace",
        );
        assert_eq!(workspace_filter.effective_origin, Some(EffectiveOrigin::Workspace));

        let mut workspace_row = row("value");
        workspace_row.effective_origin = Disclosure::Known(EffectiveOrigin::Workspace);
        workspace_row.source = Disclosure::Known(SourceFlags {
            project_shared_file: true,
            ..SourceFlags::default()
        });
        workspace_row.origin = Disclosure::Known(Some(SafeDisplayValue::boolean(false)));
        let mut withheld_origin = row("withheld");
        withheld_origin.key = PresentationKey::new("withheld", FieldPath::new(&["test", "withheld"]));
        withheld_origin.effective_origin = Disclosure::Withheld;
        withheld_origin.origin = Disclosure::Withheld;
        let rows = [workspace_row, withheld_origin];

        let selected: Vec<_> = rows.iter().filter(|r| workspace_filter.matches(r)).collect();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].key.name(), "test.setting");
        let origin_presence = ShowFilters { origin: Some(true), ..ShowFilters::default() };
        assert_eq!(rows.iter().filter(|r| origin_presence.matches(r)).count(), 1);
        let origin_absent = ShowFilters { origin: Some(false), ..ShowFilters::default() };
        assert_eq!(rows.iter().filter(|r| origin_absent.matches(r)).count(), 0);

        let rendered = render_show(&[rows[0].clone()], &[], true, false).presentation.plain_text();
        assert!(rendered.contains("effective origin: workspace"));
        assert!(rendered.contains("next-lower origin: false"));
        let withheld_text = render_show(&[rows[1].clone()], &[], true, false).presentation.plain_text();
        assert!(!withheld_text.contains("effective origin:"));

        for (value, expected) in [
            ("global", EffectiveOrigin::Global),
            ("workspace", EffectiveOrigin::Workspace),
            ("mixed", EffectiveOrigin::Mixed),
        ] {
            assert_eq!(effective_origin_filter(value), Some(expected));
        }
        assert_eq!(effective_origin_filter("session"), None);
    }

    #[test]
    fn w10_project_save_previews_and_receipts_are_target_scoped_without_fake_revision() {
        let staged = vec![ConfigPath::new(["workspace", "value"]).unwrap()];
        let masked = vec![ConfigPath::new(["workspace", "value"]).unwrap()];
        let root = save_confirmation(&[], &staged, &masked, None).presentation.plain_text();
        assert!(!root.contains("Target:"));
        assert!(root.contains("Run /config save confirm to continue."));

        let shared_preview = save_confirmation(
            &[SaveWarning::MaskedEntry],
            &staged,
            &masked,
            Some(ProjectFile::Shared),
        )
        .presentation
        .plain_text();
        assert!(shared_preview.contains("Target: project shared"));
        assert!(shared_preview.contains("Staged paths:\n  - workspace.value"));
        assert!(shared_preview.contains("Masked paths:\n  - workspace.value"));
        assert!(shared_preview.contains("Run /config save confirm --target project-shared to continue."));

        let local_preview = save_confirmation(&[], &staged, &masked, Some(ProjectFile::Local))
            .presentation
            .plain_text();
        assert!(local_preview.contains("Target: project local"));
        assert!(local_preview.contains("--target project-local"));

        let saved = project_saved(ProjectFile::Local, 3, 1, 42).presentation.plain_text();
        assert!(saved.contains("project local (.rcode/config.local.toml)"));
        assert!(saved.contains("3 entries"));
        assert!(saved.contains("1 remain in the project overlay"));
        assert!(saved.contains("revision 42"));
        assert!(!saved.to_lowercase().contains("reload"));

        let unpublished = project_saved_unpublished(ProjectFile::Shared, 3, 2).presentation.plain_text();
        assert!(unpublished.contains("project shared (.rcode/config.toml)"));
        assert!(unpublished.contains("3 entries"));
        assert!(unpublished.contains("2 remain in the project overlay"));
        assert!(!unpublished.contains("revision"));
        assert!(!unpublished.to_lowercase().contains("reload"));
        assert!(unpublished.contains("Do not retry automatically"));
        assert!(unpublished.contains("confirmation token is consumed"));

        let stale = stale_confirmation();
        assert!(!stale.is_error);
        assert!(stale.presentation.plain_text().contains("was not consumed"));
    }

    #[test]
    fn w10_scoped_show_and_status_use_scoped_editor_methods_without_global_fallback() {
        use rcode_config_contract::{
            EditOutcome, EditorFuture, EditorMutationFuture, SafePathCandidate, SaveConfirmation,
            SaveOutcome,
        };
        use rcode_protocol::OperationSource;
        use std::future::Future;
        use std::sync::Mutex;
        use std::task::{Context, Poll, Wake, Waker};

        struct ScopedRecorder {
            calls: Arc<Mutex<Vec<String>>>,
        }
        impl ConfigEditor for ScopedRecorder {
            fn inspect<'a>(&'a self, _path: Option<String>) -> EditorFuture<'a, Inspection> {
                self.calls.lock().unwrap().push("inspect".to_string());
                Box::pin(async { Ok(Inspection { rows: vec![], protected: vec![], unavailable: None, nested: None, effective_origin: Disclosure::Withheld }) })
            }
            fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus> {
                self.calls.lock().unwrap().push("status".to_string());
                Box::pin(async { Err(EditorError::SourceUnavailable) })
            }
            fn complete_path<'a>(&'a self, _prefix: &'a [String]) -> EditorFuture<'a, Vec<SafePathCandidate>> { unimplemented!() }
            fn set<'a>(&'a self, _path: String, _value: String, _source: OperationSource) -> EditorMutationFuture<'a, EditOutcome> { unimplemented!() }
            fn unset<'a>(&'a self, _path: String, _source: OperationSource) -> EditorMutationFuture<'a, EditOutcome> { unimplemented!() }
            fn save<'a>(&'a self, _token: Option<SaveConfirmation>, _source: OperationSource) -> EditorMutationFuture<'a, SaveOutcome> { unimplemented!() }
            fn inspect_scoped<'a>(&'a self, _path: Option<String>, config_scope: ConfigScope) -> EditorFuture<'a, Inspection> {
                self.calls.lock().unwrap().push(format!("inspect_scoped:{config_scope:?}"));
                Box::pin(async {
                    Ok(Inspection {
                        rows: vec![row("workspace-value")],
                        protected: vec![],
                        unavailable: None,
                        nested: None,
                        effective_origin: Disclosure::Known(EffectiveOrigin::Workspace),
                    })
                })
            }
            fn status_scoped<'a>(&'a self, config_scope: ConfigScope) -> EditorFuture<'a, EditorStatus> {
                self.calls.lock().unwrap().push(format!("status_scoped:{config_scope:?}"));
                Box::pin(async {
                    Ok(EditorStatus {
                        effective_version: 42,
                        pending_paths: vec![],
                        override_hint: rcode_config_contract::OverrideHint::None,
                        save: rcode_config_contract::SaveStatus { unsaved_entries: 0, saved_but_masked_entries: 0, unsaved_paths: vec![], saved_but_masked_paths: vec![] },
                    })
                })
            }
            fn complete_path_scoped<'a>(&'a self, _prefix: &'a [String], _scope: ConfigScope) -> EditorFuture<'a, Vec<SafePathCandidate>> { unimplemented!() }
            fn set_project<'a>(&'a self, _path: String, _value: String, _target: rcode_config_contract::ProjectTarget, _source: OperationSource) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> { unimplemented!() }
            fn unset_project<'a>(&'a self, _path: String, _target: rcode_config_contract::ProjectTarget, _source: OperationSource) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> { unimplemented!() }
            fn save_project<'a>(&'a self, _token: Option<SaveConfirmation>, _target: rcode_config_contract::ProjectTarget, _source: OperationSource) -> EditorMutationFuture<'a, rcode_config_contract::ProjectSaveOutcome> { unimplemented!() }
        }
        fn block_on<F: Future>(future: F) -> F::Output {
            struct Noop;
            impl Wake for Noop {
                fn wake(self: Arc<Self>) {}
            }
            let waker = Waker::from(Arc::new(Noop));
            let mut cx = Context::from_waker(&waker);
            let mut future = std::pin::pin!(future);
            loop {
                match future.as_mut().poll(&mut cx) {
                    Poll::Ready(value) => return value,
                    Poll::Pending => std::thread::yield_now(),
                }
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        scope.register_service::<dyn ConfigEditor>(Arc::new(ScopedRecorder { calls: Arc::clone(&calls) })).unwrap();
        let workspace = ConfigScope::Workspace { canonical_cwd: "/tmp/w10-presentation".into() };
        let shown = block_on(show_scoped(&scope, None, ShowFilters::default(), workspace.clone()));
        assert!(shown.presentation.plain_text().contains("workspace-value"));
        let status = block_on(status_scoped(&scope, workspace.clone()));
        assert!(status.presentation.plain_text().contains("Effective version: 42"));
        let global = block_on(show(&scope, None, ShowFilters::default()));
        assert!(!global.presentation.plain_text().contains("workspace-value"));
        let recorded = calls.lock().unwrap();
        assert!(recorded[0].starts_with("inspect_scoped:"));
        assert!(recorded[1].starts_with("status_scoped:"));
        assert_eq!(recorded[2], "inspect");

        let empty_scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let unavailable = block_on(show_scoped(&empty_scope, None, ShowFilters::default(), workspace));
        assert_eq!(unavailable.presentation.plain_text(), CONFIG_UNAVAILABLE);
    }
}
