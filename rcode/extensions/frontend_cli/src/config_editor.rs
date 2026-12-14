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
    /// Executes one already-parsed local `/config` invocation and returns private local text only.
    pub(crate) async fn execute(
        &mut self,
        scope: &Scope,
        invocation: &CommandInvocation,
    ) -> String {
        if invocation.command_name != "/config" {
            return config_usage().to_string();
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
                    return config_usage().to_string();
                };
                self.set(scope, &path.value, &value.value).await
            }
            Some("unset") => {
                let Some(path) = argument(invocation, "path") else {
                    return config_usage().to_string();
                };
                self.unset(scope, &path.value).await
            }
            Some("save") => match argument(invocation, "confirm") {
                Some(confirm) if confirm.value == "confirm" => self.save(scope, true).await,
                Some(_) => config_usage().to_string(),
                None => self.save(scope, false).await,
            },
            Some(_) => config_usage().to_string(),
        }
    }

    async fn show(&self, scope: &Scope, path: Option<&str>) -> String {
        if let Some(editor) = scope.service::<dyn ConfigEditor>() {
            return match editor.inspect(path.map(str::to_owned)).await {
                Ok(inspection) => render_inspection(&inspection, path.is_some()),
                Err(error) => editor_error_message(&error).to_string(),
            };
        }
        show_owner_defaults(scope, path).await
    }

    async fn status(&self, scope: &Scope) -> String {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return CONFIG_UNAVAILABLE.to_string();
        };
        match editor.status().await {
            Ok(status) => render_status(&status),
            Err(error) => editor_error_message(&error).to_string(),
        }
    }

    async fn set(&self, scope: &Scope, path: &str, value: &str) -> String {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return CONFIG_UNAVAILABLE.to_string();
        };
        match editor.set(path.to_owned(), value.to_owned()).await {
            Ok(_outcome) => "Configuration change submitted.".to_string(),
            Err(error) => editor_error_message(&error).to_string(),
        }
    }

    async fn unset(&self, scope: &Scope, path: &str) -> String {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            return CONFIG_UNAVAILABLE.to_string();
        };
        match editor.unset(path.to_owned()).await {
            Ok(_outcome) => "Configuration change submitted.".to_string(),
            Err(error) => editor_error_message(&error).to_string(),
        }
    }

    async fn save(&mut self, scope: &Scope, confirm: bool) -> String {
        let Some(editor) = scope.service::<dyn ConfigEditor>() else {
            if confirm {
                self.pending_confirmation = None;
            }
            return CONFIG_UNAVAILABLE.to_string();
        };

        let result = if confirm {
            let Some(token) = self.pending_confirmation.take() else {
                return "No save confirmation is pending.".to_string();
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
            }) => format!(
                "Saved {entry_count} entries; {saved_but_masked} remain in the live overlay."
            ),
            Ok(SaveOutcome::NoEntries) => "No configuration entries to save.".to_string(),
            Ok(SaveOutcome::ConfirmationRequired { token, warnings }) if !confirm => {
                self.pending_confirmation = Some(token);
                render_save_confirmation(&warnings)
            }
            // A confirmation call consumes precisely the supplied token. A new/stale plan is
            // never retained or retried from this terminal path.
            Ok(SaveOutcome::ConfirmationRequired { .. }) => INVALID_CONFIRMATION.to_string(),
            Err(error) => editor_error_message(&error).to_string(),
        }
    }
}

#[cfg(feature = "tui")]
/// Safe owner-declared static path candidates for Protocol completion (`CQC-API-03`).
pub(crate) async fn safe_completion_paths(scope: &Scope) -> Vec<String> {
    if let Some(editor) = scope.service::<dyn ConfigEditor>() {
        return match editor.complete_path(&[]).await {
            Ok(candidates) => candidates
                .into_iter()
                .map(|candidate| display_path(candidate.path.segments()))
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
        .map(|metadata| display_path(metadata.key().path().segments().iter().copied()))
        .collect()
}

async fn show_owner_defaults(scope: &Scope, path: Option<&str>) -> String {
    let Some(registry) = scope.service::<BindingRegistry>() else {
        return no_safe_output(path.is_some());
    };
    let Ok(graph) = registry.verify() else {
        return PRESENTATION_UNAVAILABLE.to_string();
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
        Err(_) => return PRESENTATION_UNAVAILABLE.to_string(),
    };
    let rows = match batch.dispatch(scope).await {
        Ok(rows) => rows,
        Err(_) => return PRESENTATION_UNAVAILABLE.to_string(),
    };
    render_rows(&rows, false, path.is_some())
}

fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a rcode_protocol::CommandArgument> {
    invocation.arguments.iter().find(|argument| argument.name == name)
}

fn config_usage() -> &'static str {
    "Usage: /config [show [path] | status | set <path> <value> | unset <path> | save [confirm]]"
}

fn no_safe_output(path_supplied: bool) -> String {
    if path_supplied {
        NO_SAFE_SETTING.to_string()
    } else {
        NO_SAFE_SETTINGS.to_string()
    }
}

fn render_inspection(inspection: &Inspection, path_supplied: bool) -> String {
    render_rows(&inspection.rows, true, path_supplied)
}

fn render_rows(rows: &[PresentationRow], include_effective: bool, path_supplied: bool) -> String {
    if rows.is_empty() {
        return no_safe_output(path_supplied);
    }

    let mut output = String::from("Safe configuration settings:");
    for row in rows {
        output.push('\n');
        output.push_str(&display_path(row.key.path().segments().iter().copied()));
        if let Disclosure::Known(default) = &row.default {
            output.push_str("\n  default: ");
            match default {
                Some(value) => append_safe_text(&mut output, value.as_str()),
                None => output.push_str("none"),
            }
        }
        if include_effective {
            if let Disclosure::Known(value) = &row.effective {
                output.push_str("\n  effective: ");
                append_safe_text(&mut output, value.as_str());
            }
            if let Disclosure::Known(apply) = row.apply {
                output.push_str("\n  apply: ");
                output.push_str(apply_label(apply));
            }
            if let Disclosure::Known(pending) = row.pending {
                output.push_str("\n  pending: ");
                output.push_str(if pending { "yes" } else { "no" });
            }
            if let Disclosure::Known(source) = row.source {
                output.push_str("\n  source: ");
                append_source_flags(&mut output, source);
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

fn render_status(status: &EditorStatus) -> String {
    format!(
        "Configuration status:\nEffective version: {}\nPending restart paths: {}\nOverride hint: {}\nUnsaved entries: {}\nSaved-but-masked entries: {}",
        status.effective_version,
        status.pending_paths.len(),
        override_hint_label(status.override_hint),
        status.save.unsaved_entries,
        status.save.saved_but_masked_entries,
    )
}

fn render_save_confirmation(warnings: &[SaveWarning]) -> String {
    let mut output = String::from("Save confirmation required:");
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
        output.push_str("\n- ");
        output.push_str(message);
    }
    output.push_str("\nRun /config save confirm to continue.");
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

    #[test]
    fn renders_owner_projected_rows_from_safe_cqc_disclosures() {
        assert_eq!(
            render_rows(&[projected_row()], true, false),
            "Safe configuration settings:\nfrontend.cli.prompt\n  default: default prompt\n  effective: effective prompt\n  apply: immediate\n  pending: no\n  source: built-in default"
        );
    }

    #[test]
    fn absent_loader_rendering_uses_only_the_attested_default_disclosure() {
        let row = projected_row();
        let rendered = render_rows(&[row], false, false);
        assert_eq!(
            rendered,
            "Safe configuration settings:\nfrontend.cli.prompt\n  default: default prompt"
        );
        assert!(!rendered.contains("effective prompt"));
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
            rendered,
            "Configuration status:\nEffective version: 7\nPending restart paths: 1\nOverride hint: present\nUnsaved entries: 2\nSaved-but-masked entries: 1"
        );
        assert!(!rendered.contains("private"));
        assert!(!rendered.contains("setting"));
    }

    #[test]
    fn save_warnings_are_fixed_plaintext_and_path_free() {
        let rendered = render_save_confirmation(&[
            SaveWarning::PlaintextSensitiveValue,
            SaveWarning::MaskedEntry,
        ]);
        assert_eq!(
            rendered,
            "Save confirmation required:\n- Sensitive values will be saved as plaintext.\n- Some settings are masked by higher-priority sources.\nRun /config save confirm to continue."
        );
        assert!(!rendered.contains("path"));
        assert!(!rendered.contains("value ="));
    }

    #[test]
    fn editor_errors_hide_terminal_observer_diagnostics() {
        let rendered = editor_error_message(&EditorError::TerminalObserverPanic {
            observer_id: "private-observer",
            effective_version: 99,
        });
        assert_eq!(rendered, "Configuration operation failed.");
        assert!(!rendered.contains("private-observer"));
        assert!(!rendered.contains("99"));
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

        assert_eq!(
            render_rows(&[row], true, false),
            r#"Safe configuration settings:
frontend.cli."line\n\u001B[2J"
  default: first\u000Asecond\u001B[2J\u009B3m\u2028last
  effective: current\u000D\u000A\u001B]0;unsafe\u0007
  apply: immediate
  pending: no
  source: built-in default"#
        );
    }

    #[test]
    fn static_paths_are_encoded_as_toml_dotted_keys() {
        assert_eq!(display_path(["frontend", "provider.name"]), "frontend.\"provider.name\"");
        assert_eq!(display_path(["frontend", "key name"]), "frontend.\"key name\"");
    }
}
