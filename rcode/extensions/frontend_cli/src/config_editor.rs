//! Private local configuration-editor rendering (`CLI-API-09`, `CQC-API-02..03`).

use rcode_config_contract::{
    ApplyTiming, BindingRegistry, ConfigEditor, Disclosure, EditorError, EditorStatus, Inspection,
    OverrideHint, PresentationBatch, PresentationEvidence, PresentationInput, PresentationRequest,
    PresentationRow, PresentationView, SaveConfirmation, SaveOutcome, SaveWarning, SourceFlags,
};
use rcode_core::Scope;
use rcode_protocol::CommandInvocation;
use std::fmt::Write as _;
use std::sync::Arc;
/// Private local output with semantic spans for the optional TUI.
pub(crate) struct PrivateOutput {
    pub(crate) text: String,
    #[cfg(feature = "tui")]
    pub(crate) styles: Vec<(std::ops::Range<usize>, PrivateRole)>,
    #[cfg(feature = "tui")]
    pub(crate) receipt: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrivateRole {
    Heading,
    Path,
    Label,
    Value,
    Notice,
    Warning,
    Error,
}

impl Default for PrivateOutput {
    fn default() -> Self {
        Self {
            text: String::new(),
            #[cfg(feature = "tui")]
            styles: Vec::new(),
            #[cfg(feature = "tui")]
            receipt: false,
        }
    }
}

impl PrivateOutput {
    pub(crate) fn with_role(text: &str, role: PrivateRole) -> Self {
        let mut output = Self::default();
        output.push_role(text, role);
        output
    }
    pub(crate) fn receipt(text: impl Into<String>, role: PrivateRole) -> Self {
        let text = text.into();
        #[cfg(feature = "tui")]
        let styles = if text.is_empty() {
            Vec::new()
        } else {
            vec![(0..text.len(), role)]
        };
        #[cfg(not(feature = "tui"))]
        let _ = role;
        Self {
            text,
            #[cfg(feature = "tui")]
            styles,
            #[cfg(feature = "tui")]
            receipt: true,
        }
    }

    #[cfg(feature = "tui")]
    pub(crate) fn is_receipt(&self) -> bool {
        self.receipt
    }

    fn push_str(&mut self, text: &str) {
        self.text.push_str(text);
    }

    fn push_role(&mut self, text: &str, role: PrivateRole) {
        self.push_with_role(role, |output| output.push_str(text));
    }

    fn push_safe_role(&mut self, value: &str, role: PrivateRole) {
        self.push_with_role(role, |output| append_safe_text(output, value));
    }

    fn push_display_role(&mut self, value: impl std::fmt::Display, role: PrivateRole) {
        self.push_with_role(role, |output| {
            let _ = write!(output, "{value}");
        });
    }

    fn push_with_role(&mut self, role: PrivateRole, append: impl FnOnce(&mut String)) {
        #[cfg(feature = "tui")]
        let start = self.text.len();
        append(&mut self.text);
        #[cfg(feature = "tui")]
        {
            let end = self.text.len();
            if start < end {
                self.styles.push((start..end, role));
            }
        }
        #[cfg(not(feature = "tui"))]
        let _ = role;
    }
}

fn private_receipt_notice(text: &str) -> PrivateOutput {
    PrivateOutput::receipt(text, PrivateRole::Notice)
}

fn private_receipt_error(text: &str) -> PrivateOutput {
    PrivateOutput::receipt(text, PrivateRole::Error)
}

fn editor_error_output(error: &EditorError) -> PrivateOutput {
    private_receipt_error(editor_error_message(error))
}

fn push_row_field_label(output: &mut PrivateOutput, label: &str) {
    output.push_str("\n  ");
    output.push_role(label, PrivateRole::Label);
    output.push_str(" ");
}

fn push_status_field(output: &mut PrivateOutput, label: &str, value: impl std::fmt::Display) {
    output.push_str("\n");
    output.push_role(label, PrivateRole::Label);
    output.push_str(" ");
    output.push_display_role(value, PrivateRole::Value);
}


const CONFIG_UNAVAILABLE: &str = "Configuration editor is unavailable.";
const NO_SAFE_SETTINGS: &str = "No safely presentable settings.";
const NO_SAFE_SETTING: &str = "No safe setting is registered for that path.";
const PRESENTATION_UNAVAILABLE: &str = "Configuration presentation is unavailable.";
const INVALID_CONFIRMATION: &str = "Save confirmation is no longer valid.";

/// One private command continuation for one CLI/TUI instance.
///
/// The only retained capability is the Loader-issued one-shot token for the exact pending save
/// plan. Configuration inputs and rendered values are never retained here.
#[derive(Default)]
pub(crate) struct LocalEditor {
    pending_confirmation: Option<SaveConfirmation>,
}

impl LocalEditor {
    /// Executes one already-parsed local `/config` invocation and returns private local output only.
    pub(crate) async fn execute(
        &mut self,
        scope: &Scope,
        invocation: &CommandInvocation,
    ) -> PrivateOutput {
        if invocation.command_name != "/config" {
            return private_receipt_notice(config_usage());
        }

        let action = argument(invocation, "action").map(|argument| argument.value.as_str());
        match action {
            None => self.show(scope, None).await,
            Some("show") => {
                self.show(
                    scope,
                    argument(invocation, "path").map(|argument| argument.value.as_str()),
                )
                .await
            }
            Some("status") => self.status(scope).await,
            Some("set") => {
                let (Some(path), Some(value)) = (
                    argument(invocation, "path"),
                    argument(invocation, "value"),
                ) else {
                    return private_receipt_notice(config_usage());
                };
                self.set(scope, &path.value, &value.value).await
            }
            Some("unset") => {
                let Some(path) = argument(invocation, "path") else {
                    return private_receipt_notice(config_usage());
                };
                self.unset(scope, &path.value).await
            }
            Some("save") => match argument(invocation, "confirm") {
                Some(confirm) if confirm.value == "confirm" => self.save(scope, true).await,
                Some(_) => private_receipt_notice(config_usage()),
                None => self.save(scope, false).await,
            },
            Some(_) => private_receipt_notice(config_usage()),
        }
    }

    async fn show(&self, scope: &Scope, path: Option<&str>) -> PrivateOutput {
        if let Some(editor) = scope.service::<dyn ConfigEditor>() {
            return match editor.inspect(path.map(str::to_owned)).await {
                Ok(inspection) => render_inspection(&inspection, path.is_some()),
                Err(error) => editor_error_output(&error),
            };
        }
        show_owner_defaults(scope, path).await
    }

    async fn status(&self, scope: &Scope) -> PrivateOutput {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return private_receipt_error(CONFIG_UNAVAILABLE);
        };
        match editor.status().await {
            Ok(status) => render_status(&status),
            Err(error) => editor_error_output(&error),
        }
    }

    async fn set(&self, scope: &Scope, path: &str, value: &str) -> PrivateOutput {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return private_receipt_error(CONFIG_UNAVAILABLE);
        };
        match editor.set(path.to_owned(), value.to_owned()).await {
            Ok(_outcome) => private_receipt_notice("Configuration change submitted."),
            Err(error) => editor_error_output(&error),
        }
    }

    async fn unset(&self, scope: &Scope, path: &str) -> PrivateOutput {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return private_receipt_error(CONFIG_UNAVAILABLE);
        };
        match editor.unset(path.to_owned()).await {
            Ok(_outcome) => private_receipt_notice("Configuration change submitted."),
            Err(error) => editor_error_output(&error),
        }
    }

    async fn save(&mut self, scope: &Scope, confirm: bool) -> PrivateOutput {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            if confirm {
                self.pending_confirmation = None;
            }
            return private_receipt_error(CONFIG_UNAVAILABLE);
        };

        let result = if confirm {
            let Some(token) = self.pending_confirmation.take() else {
                return private_receipt_notice("No save confirmation is pending.");
            };
            editor.save(Some(token)).await
        } else {
            // A new plan replaces any earlier, unconsumed confirmation for this UI instance.
            self.pending_confirmation = None;
            editor.save(None).await
        };

        match result {
            Ok(SaveOutcome::Saved {
                entry_count,
                saved_but_masked,
            }) => {
                saved_receipt(entry_count, saved_but_masked)
            }
            Ok(SaveOutcome::NoEntries) => {
                private_receipt_notice("No configuration entries to save.")
            }
            Ok(SaveOutcome::ConfirmationRequired { token, warnings }) if !confirm => {
                self.pending_confirmation = Some(token);
                render_save_confirmation(&warnings)
            }
            // A confirmation call consumes precisely the supplied token. A new/stale plan is
            // never retained or retried from this terminal path.
            Ok(SaveOutcome::ConfirmationRequired { .. }) => {
                private_receipt_error(INVALID_CONFIRMATION)
            }
            Err(error) => editor_error_output(&error),
        }
    }
}

#[cfg(feature = "tui")]
/// Safe owner-declared static path candidates for Protocol completion (`CQC-API-03`).
pub(crate) async fn safe_completion_paths(scope: &Scope) -> Vec<rcode_protocol::SegmentedCandidate> {

    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.complete_path(&[]).await {
            Ok(candidates) => candidates
                .into_iter()
                .map(|candidate| display_segmented_path(candidate.path.segments()))
                .collect(),
            Err(_) => Vec::new(),
        };
    }

    let Some(registry) = scope.service::<BindingRegistry>() else {
        return Vec::new();
    };
    let Ok(graph) = registry.verify() else {
        return Vec::new();
    };
    graph
        .presentation_metadata_iter()
        .map(|metadata| display_segmented_path(metadata.key().path().segments().iter().copied()))
        .collect()
}

async fn show_owner_defaults(scope: &Scope, path: Option<&str>) -> PrivateOutput {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return no_safe_output(path.is_some());
    };
    let Ok(graph) = registry.verify() else {
        return private_receipt_error(PRESENTATION_UNAVAILABLE);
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
        Err(_) => return private_receipt_error(PRESENTATION_UNAVAILABLE),
    };
    let rows = match batch.dispatch(scope).await {
        Ok(rows) => rows,
        Err(_) => return private_receipt_error(PRESENTATION_UNAVAILABLE),
    };
    render_rows(&rows, false, path.is_some())
}

fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a rcode_protocol::CommandArgument> {
    invocation.arguments.iter().find(|argument| argument.name == name)
}

fn config_usage() -> &'static str {
    "Usage: /config [show [path] | status | set <path> <value> | unset <path> | save [confirm]]"
}

fn no_safe_output(path_supplied: bool) -> PrivateOutput {
    if path_supplied {
        PrivateOutput::with_role(NO_SAFE_SETTING, PrivateRole::Error)
    } else {
        PrivateOutput::with_role(NO_SAFE_SETTINGS, PrivateRole::Error)
    }
}

fn render_inspection(inspection: &Inspection, path_supplied: bool) -> PrivateOutput {
    render_rows(&inspection.rows, true, path_supplied)
}

fn render_rows(rows: &[PresentationRow], include_effective: bool, path_supplied: bool) -> PrivateOutput {
    if rows.is_empty() {
        return no_safe_output(path_supplied);
    }

    let mut output = PrivateOutput::default();
    output.push_role("Safe configuration settings:", PrivateRole::Heading);
    for row in rows {
        output.push_str("\n");
        let path = display_path(row.key.path().segments().iter().copied());
        output.push_role(&path, PrivateRole::Path);
        if let Disclosure::Known(default) = &row.default {
            push_row_field_label(&mut output, "default:");
            match default {
                Some(value) => output.push_safe_role(value.as_str(), PrivateRole::Value),
                None => output.push_role("none", PrivateRole::Value),
            }
        }
        if include_effective {
            if let Disclosure::Known(value) = &row.effective {
                push_row_field_label(&mut output, "effective:");
                output.push_safe_role(value.as_str(), PrivateRole::Value);
            }
            if let Disclosure::Known(apply) = row.apply {
                push_row_field_label(&mut output, "apply:");
                output.push_role(apply_label(apply), PrivateRole::Value);
            }
            if let Disclosure::Known(pending) = row.pending {
                push_row_field_label(&mut output, "pending:");
                output.push_role(if pending { "yes" } else { "no" }, PrivateRole::Value);
            }
            if let Disclosure::Known(source) = row.source {
                push_row_field_label(&mut output, "source:");
                output.push_with_role(PrivateRole::Value, |text| append_source_flags(text, source));
            }
        }
    }
    output
}

#[cfg(feature = "tui")]
/// Escapes untrusted text before private TUI rendering (`CLI-EXC-08`).
pub(crate) fn escape_private_text(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    append_safe_text(&mut output, value);
    output
}

fn append_safe_text(output: &mut String, value: &str) {
    for character in value.chars() {
        if is_display_control(character) {
            append_unicode_escape(output, character);
        } else {
            output.push(character);
        }
    }
}

fn is_display_control(character: char) -> bool {
    character.is_control() || matches!(character, '\u{2028}' | '\u{2029}')
}

fn append_unicode_escape(output: &mut String, character: char) {
    let codepoint = character as u32;
    if codepoint <= 0xffff {
        let _ = write!(output, "\\u{codepoint:04X}");
    } else {
        let _ = write!(output, "\\U{codepoint:08X}");
    }
}

fn render_status(status: &EditorStatus) -> PrivateOutput {
    let mut output = PrivateOutput::default();
    output.push_role("Configuration status:", PrivateRole::Heading);
    push_status_field(&mut output, "Effective version:", status.effective_version);
    push_status_field(
        &mut output,
        "Pending restart paths:",
        status.pending_paths.len(),
    );
    push_status_field(
        &mut output,
        "Override hint:",
        override_hint_label(status.override_hint),
    );
    push_status_field(
        &mut output,
        "Unsaved entries:",
        status.save.unsaved_entries,
    );
    push_status_field(
        &mut output,
        "Saved-but-masked entries:",
        status.save.saved_but_masked_entries,
    );
    output
}

fn saved_receipt(entry_count: usize, saved_but_masked: usize) -> PrivateOutput {
    PrivateOutput::receipt(
        format!(
            "Saved {entry_count} entries; {saved_but_masked} remain in the live overlay."
        ),
        PrivateRole::Notice,
    )
}

fn render_save_confirmation(warnings: &[SaveWarning]) -> PrivateOutput {
    let mut output = PrivateOutput::default();
    output.push_role("Save confirmation required:", PrivateRole::Heading);
    for warning in warnings {
        let message = match warning {
            SaveWarning::PlaintextCredential => "Credentials will be saved as plaintext.",
            SaveWarning::PlaintextSensitiveValue => "Sensitive values will be saved as plaintext.",
            SaveWarning::UnknownSetting => "Unknown settings will be saved as plaintext.",
            SaveWarning::MaskedEntry => "Some settings are masked by higher-priority sources.",
            SaveWarning::TargetMetadataChanged => "The target file metadata changed.",
            SaveWarning::ReplacedValueFormattingLoss => {
                "Replacing values may lose existing formatting."
            }
        };
        output.push_str("\n");
        output.push_with_role(PrivateRole::Warning, |text| {
            text.push_str("- ");
            text.push_str(message);
        });
    }
    output.push_str("\n");
    output.push_role(
        "Run /config save confirm to continue.",
        PrivateRole::Notice,
    );
    output
}

fn editor_error_message(error: &EditorError) -> &'static str {
    match error {
        EditorError::InvalidPath => "Invalid configuration path.",
        EditorError::InvalidInput => "Configuration value was rejected.",
        EditorError::ValidationRejected => "Configuration change was rejected.",
        EditorError::SourceUnavailable => "Configuration source is unavailable.",
        EditorError::Conflict => "Configuration source changed; save was not written.",
        EditorError::InvalidConfirmation => INVALID_CONFIRMATION,
        EditorError::SaveFailed => "Configuration save failed.",
        EditorError::Cancelled => "Configuration operation cancelled.",
        EditorError::TerminalObserverPanic { .. } => "Configuration operation failed.",
    }
}

fn override_hint_label(hint: OverrideHint) -> &'static str {
    match hint {
        OverrideHint::None => "none",
        OverrideHint::Present => "present",
        OverrideHint::Unknown => "unknown",
    }
}

fn apply_label(apply: ApplyTiming) -> &'static str {
    match apply {
        ApplyTiming::Immediate => "immediate",
        ApplyTiming::NextUse => "next use",
        ApplyTiming::NextTurn => "next turn",
        ApplyTiming::NewSession => "new session",
        ApplyTiming::Restart => "restart",
        ApplyTiming::OwnerDefined(_) => "owner-defined",
    }
}

fn append_source_flags(output: &mut String, source: SourceFlags) {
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
    for (present, label) in flags {
        if present {
            if !first {
                output.push_str(", ");
            }
            output.push_str(label);
            first = false;
        }
    }
    if first {
        output.push_str("none");
    }
}

fn display_path<I, S>(segments: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut output = String::new();
    for segment in segments {
        if !output.is_empty() {
            output.push('.');
        }
        append_toml_key(&mut output, segment.as_ref());
    }
    output
}

#[cfg(feature = "tui")]
fn display_segmented_path<I, S>(segments: I) -> rcode_protocol::SegmentedCandidate
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut value = String::new();
    let mut boundaries = Vec::new();
    let mut first = true;
    for segment in segments {
        if !first {
            value.push('.');
            boundaries.push(value.len());
        }
        append_toml_key(&mut value, segment.as_ref());
        first = false;
    }
    rcode_protocol::SegmentedCandidate { value, boundaries }
}


fn append_toml_key(output: &mut String, segment: &str) {
    if !segment.is_empty()
        && segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        output.push_str(segment);
        return;
    }

    output.push('"');
    for character in segment.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{8}' => output.push_str("\\b"),
            '\t' => output.push_str("\\t"),
            '\n' => output.push_str("\\n"),
            '\u{c}' => output.push_str("\\f"),
            '\r' => output.push_str("\\r"),
            value if is_display_control(value) => append_unicode_escape(output, value),
            value => output.push(value),
        }
    }
    output.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{FieldPath, PresentationKey, SafeDisplayValue};
    use rcode_core::ConfigPath;

    const TEST_PATH: FieldPath = FieldPath::new(&["frontend", "cli", "prompt"]);

    fn projected_row() -> PresentationRow {
        PresentationRow {
            key: PresentationKey::new("test.prompt", TEST_PATH),
            default: Disclosure::Known(Some(SafeDisplayValue::from_owner_projection(
                "default prompt",
            ))),
            effective: Disclosure::Known(SafeDisplayValue::from_owner_projection(
                "effective prompt",
            )),
            apply: Disclosure::Known(ApplyTiming::Immediate),
            pending: Disclosure::Known(false),
            source: Disclosure::Known(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
        }
    }

    #[cfg(feature = "tui")]
    fn assert_role(output: &PrivateOutput, role: PrivateRole, expected: &str) {
        assert!(output.styles.iter().any(|(range, actual)| {
            *actual == role && &output.text[range.clone()] == expected
        }));
    }

    #[cfg(feature = "tui")]
    fn assert_valid_role_ranges(output: &PrivateOutput) {
        let mut previous_end = 0;
        for (range, _) in &output.styles {
            assert!(range.start < range.end);
            assert!(range.start >= previous_end);
            assert!(output.text.is_char_boundary(range.start));
            assert!(output.text.is_char_boundary(range.end));
            assert!(!output.text[range.clone()].contains('\n'));
            previous_end = range.end;
        }
    }

    #[cfg(feature = "tui")]
    #[test]
    fn receipt_classification_is_explicit_and_fail_closed() {
        let receipt = PrivateOutput::receipt("Safe feedback.", PrivateRole::Notice);
        assert!(receipt.is_receipt());
        assert_role(&receipt, PrivateRole::Notice, "Safe feedback.");
        assert_valid_role_ranges(&receipt);

        assert!(!PrivateOutput::default().is_receipt());
        for role in [
            PrivateRole::Heading,
            PrivateRole::Path,
            PrivateRole::Label,
            PrivateRole::Value,
            PrivateRole::Notice,
            PrivateRole::Warning,
            PrivateRole::Error,
        ] {
            assert!(!PrivateOutput::with_role("Unclassified output.", role).is_receipt());
        }

        let empty_receipt = PrivateOutput::receipt(String::new(), PrivateRole::Error);
        assert!(empty_receipt.is_receipt());
        assert!(empty_receipt.styles.is_empty());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn only_safe_feedback_and_mutation_receipts_are_classified() {
        assert!(private_receipt_notice(config_usage()).is_receipt());
        assert!(private_receipt_error(CONFIG_UNAVAILABLE).is_receipt());
        assert!(editor_error_output(&EditorError::ValidationRejected).is_receipt());
        assert!(private_receipt_notice("Configuration change submitted.").is_receipt());
        assert!(private_receipt_notice("No configuration entries to save.").is_receipt());
        assert!(private_receipt_notice("No save confirmation is pending.").is_receipt());
        assert!(private_receipt_error(INVALID_CONFIRMATION).is_receipt());

        let saved = saved_receipt(4, 2);
        assert_eq!(
            saved.text,
            "Saved 4 entries; 2 remain in the live overlay."
        );
        assert!(saved.is_receipt());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn value_bearing_inspection_status_and_confirmation_remain_overlays() {
        let inspection = render_inspection(
            &Inspection {
                rows: vec![projected_row()],
            },
            false,
        );
        assert!(inspection.text.contains("effective prompt"));
        assert!(!inspection.is_receipt());

        let status = render_status(&EditorStatus {
            effective_version: 7,
            pending_paths: Vec::new(),
            override_hint: OverrideHint::None,
            save: rcode_config_contract::SaveStatus {
                unsaved_entries: 3,
                saved_but_masked_entries: 1,
            },
        });
        assert!(!status.is_receipt());

        let confirmation = render_save_confirmation(&[SaveWarning::MaskedEntry]);
        assert!(!confirmation.is_receipt());
        assert!(!no_safe_output(false).is_receipt());
    }

    #[test]
    fn renders_owner_projected_rows_from_safe_cqc_disclosures() {
        let rendered = render_rows(&[projected_row()], true, false);
        assert_eq!(
            rendered.text,
            "Safe configuration settings:\nfrontend.cli.prompt\n  default: default prompt\n  effective: effective prompt\n  apply: immediate\n  pending: no\n  source: built-in default"
        );
    }

    #[test]
    fn absent_loader_rendering_uses_only_the_attested_default_disclosure() {
        let rendered = render_rows(&[projected_row()], false, false);
        assert_eq!(
            rendered.text,
            "Safe configuration settings:\nfrontend.cli.prompt\n  default: default prompt"
        );
        assert!(!rendered.text.contains("effective prompt"));
    }

    #[test]
    fn status_reports_aggregate_counts_without_printing_pending_paths() {
        let status = EditorStatus {
            effective_version: 7,
            pending_paths: vec![ConfigPath::new(["private", "setting"]).unwrap()],
            override_hint: OverrideHint::Present,
            save: rcode_config_contract::SaveStatus {
                unsaved_entries: 2,
                saved_but_masked_entries: 1,
            },
        };
        let rendered = render_status(&status);
        assert_eq!(
            rendered.text,
            "Configuration status:\nEffective version: 7\nPending restart paths: 1\nOverride hint: present\nUnsaved entries: 2\nSaved-but-masked entries: 1"
        );
        assert!(!rendered.text.contains("private"));
        assert!(!rendered.text.contains("setting"));
        #[cfg(feature = "tui")]
        {
            assert_role(&rendered, PrivateRole::Heading, "Configuration status:");
            assert_role(&rendered, PrivateRole::Label, "Effective version:");
            assert_role(&rendered, PrivateRole::Value, "7");
            assert_valid_role_ranges(&rendered);
        }
    }

    #[test]
    fn save_warnings_are_fixed_plaintext_and_path_free() {
        let rendered = render_save_confirmation(&[
            SaveWarning::PlaintextSensitiveValue,
            SaveWarning::MaskedEntry,
        ]);
        assert_eq!(
            rendered.text,
            "Save confirmation required:\n- Sensitive values will be saved as plaintext.\n- Some settings are masked by higher-priority sources.\nRun /config save confirm to continue."
        );
        assert!(!rendered.text.contains("path"));
        assert!(!rendered.text.contains("value ="));
        #[cfg(feature = "tui")]
        {
            assert_role(
                &rendered,
                PrivateRole::Heading,
                "Save confirmation required:",
            );
            assert_role(
                &rendered,
                PrivateRole::Warning,
                "- Sensitive values will be saved as plaintext.",
            );
            assert_role(
                &rendered,
                PrivateRole::Notice,
                "Run /config save confirm to continue.",
            );
            assert_valid_role_ranges(&rendered);
        }
    }

    #[test]
    fn editor_errors_hide_terminal_observer_diagnostics() {
        let rendered = editor_error_output(&EditorError::TerminalObserverPanic {
            observer_id: "private-observer",
            effective_version: 99,
        });
        assert_eq!(rendered.text, "Configuration operation failed.");
        assert!(!rendered.text.contains("private-observer"));
        assert!(!rendered.text.contains("99"));
        #[cfg(feature = "tui")]
        assert_role(&rendered, PrivateRole::Error, "Configuration operation failed.");
    }

    #[cfg(feature = "tui")]
    #[test]
    fn styles_typed_fields_without_interpreting_value_markup() {
        const PATH: FieldPath = FieldPath::new(&["frontend", "cli", "theme.{red}"]);
        let mut row = projected_row();
        row.key = PresentationKey::new("test.theme", PATH);
        row.default = Disclosure::Known(Some(SafeDisplayValue::from_owner_projection(
            "{red} **literal**\u{001b}é",
        )));
        let rendered = render_rows(&[row], false, false);

        assert_eq!(
            rendered.text,
            "Safe configuration settings:\nfrontend.cli.\"theme.{red}\"\n  default: {red} **literal**\\u001Bé"
        );
        assert_eq!(rendered.styles.len(), 4);
        assert_role(
            &rendered,
            PrivateRole::Heading,
            "Safe configuration settings:",
        );
        assert_role(
            &rendered,
            PrivateRole::Path,
            "frontend.cli.\"theme.{red}\"",
        );
        assert_role(&rendered, PrivateRole::Label, "default:");
        assert_role(
            &rendered,
            PrivateRole::Value,
            "{red} **literal**\\u001Bé",
        );
        assert_valid_role_ranges(&rendered);
    }

    #[test]
    fn escapes_controls_in_owner_values_and_static_paths() {
        const PATH: FieldPath = FieldPath::new(&["frontend", "cli", "line\n\u{001b}[2J"]);
        let row = PresentationRow {
            key: PresentationKey::new("test.prompt", PATH),
            default: Disclosure::Known(Some(SafeDisplayValue::from_owner_projection(
                "first\nsecond\u{001b}[2J\u{009b}3m\u{2028}last",
            ))),
            effective: Disclosure::Known(SafeDisplayValue::from_owner_projection(
                "current\r\n\u{001b}]0;unsafe\u{0007}",
            )),
            apply: Disclosure::Known(ApplyTiming::Immediate),
            pending: Disclosure::Known(false),
            source: Disclosure::Known(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
        };
        let rendered = render_rows(&[row], true, false);
        assert_eq!(
            rendered.text,
            r#"Safe configuration settings:
frontend.cli."line\n\u001B[2J"
  default: first\u000Asecond\u001B[2J\u009B3m\u2028last
  effective: current\u000D\u000A\u001B]0;unsafe\u0007
  apply: immediate
  pending: no
  source: built-in default"#
        );
        #[cfg(feature = "tui")]
        assert_valid_role_ranges(&rendered);
    }

    #[test]
    fn static_paths_are_encoded_as_toml_dotted_keys() {
        assert_eq!(display_path(["frontend", "provider.name"]), "frontend.\"provider.name\"");
        assert_eq!(display_path(["frontend", "key name"]), "frontend.\"key name\"");
    }
    #[cfg(feature = "tui")]
    #[test]
    fn segmented_static_paths_stop_only_after_separating_dots() {
        let candidate = display_segmented_path(["providers", "é.x", "api_key"]);
        assert_eq!(candidate.value, "providers.\"é.x\".api_key");
        assert_eq!(candidate.boundaries, vec![10, 17]);
        assert_eq!(
            candidate.value.get(..candidate.boundaries[0]),
            Some("providers.")
        );
        assert_eq!(
            candidate.value.get(..candidate.boundaries[1]),
            Some("providers.\"é.x\".")
        );
        assert!(candidate
            .boundaries
            .iter()
            .all(|&boundary| candidate.value.is_char_boundary(boundary)));
    }

}
