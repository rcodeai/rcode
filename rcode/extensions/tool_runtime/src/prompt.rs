//! `WorkspaceContext` system prompt provider (`TOOL-API-01`, `SPM-API-02`).

use crate::config::{self, EditMode};
use crate::EditModeSampler;
use rcode_core::{ConfigSnapshot, CoreResult};
use rcode_protocol::{keys, FileAction, SessionMeta, ShellAction, WorkspacePolicy};
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, PromptSectionKind, SystemPromptProvider,
};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

pub(crate) const WORKSPACE_CONTEXT_PROVIDER_ID: &str = "tool_runtime.workspace_context";

/// Concise, deterministic, nonsecret summary of the effective workspace tool policy.
///
/// Spec: TOOL-API-01, SPM-API-02, DIR-INV-07
pub(crate) struct WorkspaceContextProvider {
    edit_mode_default: Arc<EditModeSampler>,
}

impl WorkspaceContextProvider {
    pub(crate) fn new(edit_mode_default: Arc<EditModeSampler>) -> Self {
        Self { edit_mode_default }
    }
}

impl SystemPromptProvider for WorkspaceContextProvider {
    fn id(&self) -> &'static str {
        WORKSPACE_CONTEXT_PROVIDER_ID
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let Some(policy) = ctx.workspace_policy else {
            return Ok(None);
        };
        let default_mode = config_edit_mode_default(
            ctx.pinned_config,
            self.edit_mode_default.sample(),
        );
        let edit_mode = config::effective_edit_mode(ctx.scope, default_mode);
        let workspace_root = effective_workspace_root(policy, ctx);

        let (shell_allow, shell_deny, shell_ask) = shell_action_counts(policy);
        let (file_allow, file_deny, file_ask) = file_action_counts(policy);
        let (virtual_allow, virtual_deny, virtual_ask) = virtual_action_counts(policy);

        let mut content = String::new();
        content.push_str("Workspace: ");
        content.push_str(&workspace_root.to_string_lossy());
        content.push('\n');
        content.push_str("Edit mode: ");
        content.push_str(edit_mode.as_str());
        content.push('\n');
        content.push_str(&format!(
            "Shell: default {}, rules allow={}, deny={}, ask={}, profile={}, bashrc={}\n",
            shell_action_name(policy.shell.default_action),
            shell_allow,
            shell_deny,
            shell_ask,
            policy.shell.load_profile,
            policy.shell.load_bashrc,
        ));
        content.push_str(&format!(
            "Files: default allow inside workspace and ask outside, rules allow={}, deny={}, ask={}\n",
            file_allow, file_deny, file_ask,
        ));
        content.push_str(&format!(
            "Virtual files: provider default governs unmatched targets, rules allow={}, deny={}, ask={}\n",
            virtual_allow, virtual_deny, virtual_ask,
        ));
        Ok(Some(content))
    }
}

fn config_edit_mode_default(snapshot: &ConfigSnapshot, fallback: EditMode) -> EditMode {
    snapshot
        .raw_section(config::NAMESPACE)
        .and_then(|section| section.get("edit_mode"))
        .and_then(serde_json::Value::as_str)
        .and_then(EditMode::parse)
        .unwrap_or(fallback)
}

fn effective_workspace_root(policy: &WorkspacePolicy, ctx: &PromptContext<'_>) -> PathBuf {
    let session_directory = ctx
        .session_meta
        .and_then(|meta| meta.directory.as_ref())
        .cloned()
        .or_else(|| {
            ctx.scope
                .get_inherited::<SessionMeta>(&keys::SESSION_META)
                .ok()
                .flatten()
                .and_then(|meta| meta.directory)
        });
    let root = if policy.workspace_root.is_absolute() {
        policy.workspace_root.clone()
    } else if let Some(base) = policy.base_directory.as_ref() {
        base.join(&policy.workspace_root)
    } else if let Some(directory) = session_directory.as_ref() {
        directory.join(&policy.workspace_root)
    } else {
        policy.workspace_root.clone()
    };
    normalize_lexical_path(&root)
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        if component == Component::CurDir {
            continue;
        }
        normalized.push(component.as_os_str());
    }
    if normalized.as_os_str().is_empty() {
        path.to_path_buf()
    } else {
        normalized
    }
}

fn shell_action_name(action: ShellAction) -> &'static str {
    match action {
        ShellAction::Allow => "allow",
        ShellAction::Deny => "deny",
        ShellAction::Ask => "ask",
    }
}

fn shell_action_counts(policy: &WorkspacePolicy) -> (usize, usize, usize) {
    let (mut allow, mut deny, mut ask) = (0, 0, 0);
    for rule in &policy.shell.execute_policy {
        match rule.action {
            ShellAction::Allow => allow += 1,
            ShellAction::Deny => deny += 1,
            ShellAction::Ask => ask += 1,
        }
    }
    (allow, deny, ask)
}

fn file_action_counts(policy: &WorkspacePolicy) -> (usize, usize, usize) {
    let (mut allow, mut deny, mut ask) = (0, 0, 0);
    for rule in &policy.files.rules {
        match rule.action {
            FileAction::Allow => allow += 1,
            FileAction::Deny => deny += 1,
            FileAction::Ask => ask += 1,
        }
    }
    (allow, deny, ask)
}

fn virtual_action_counts(policy: &WorkspacePolicy) -> (usize, usize, usize) {
    let (mut allow, mut deny, mut ask) = (0, 0, 0);
    for rule in &policy.virtual_files.rules {
        match rule.action {
            FileAction::Allow => allow += 1,
            FileAction::Deny => deny += 1,
            FileAction::Ask => ask += 1,
        }
    }
    (allow, deny, ask)
}
