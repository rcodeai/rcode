#![forbid(unsafe_code)]

use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointParticipation, ConfigDiagnostic, ConfigSnapshot,
    ConfigValidationPayload, CoreError, CoreResult, Extension, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{
    hooks, ParamType, ParameterSpec, Tool, ToolDefinition, ToolRegistry, TurnInputHookPayload,
    WorkspacePolicy,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::sync::Arc;

/// Configuration section owned by this extension.
pub const NAMESPACE: &str = "starter_template";

/// Visible tool registered by this extension.
pub const ECHO_NOTE_TOOL: &str = "echo_note";

const EXTENSION_NAME: &str = "starter_template";
const EMPTY_TURN_REPLY: &str = "A non-empty turn input is required.";

/// Hot-reloadable settings for the starter extension.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StarterTemplateConfig {
    /// Prefix emitted before every echoed note; limited to 64 characters and no line breaks.
    pub echo_prefix: String,
    /// Maximum number of Unicode scalar values accepted in a note.
    pub max_note_chars: usize,
    /// Whether blank `session.before_turn` input is rejected.
    pub block_empty_turns: bool,
}

impl Default for StarterTemplateConfig {
    fn default() -> Self {
        Self {
            echo_prefix: "[echo] ".to_string(),
            max_note_chars: 500,
            block_empty_turns: true,
        }
    }
}

impl StarterTemplateConfig {
    fn validate_diagnostic(&self) -> Result<(), ConfigDiagnostic> {
        if self.max_note_chars == 0 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                "max_note_chars",
                "range",
                "set max_note_chars to 1 or greater",
            ));
        }
        if self.echo_prefix.chars().count() > 64 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                "echo_prefix",
                "range",
                "use an echo_prefix of at most 64 characters",
            ));
        }
        if self.echo_prefix.contains('\n') || self.echo_prefix.contains('\r') {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                "echo_prefix",
                "invalid_value",
                "remove line breaks from echo_prefix",
            ));
        }
        Ok(())
    }
}

fn section_type_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "invalid_type",
        "configure the starter_template section as a table",
    )
}

fn unknown_field_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "unknown_field",
        "remove unknown keys from the starter_template section",
    )
}

fn field_type_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, "invalid_type", guidance)
}

fn read_config_diagnostic(
    snapshot: &ConfigSnapshot,
) -> Result<StarterTemplateConfig, ConfigDiagnostic> {
    let Some(section) = snapshot.raw_section(NAMESPACE) else {
        return Ok(StarterTemplateConfig::default());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "echo_prefix" | "max_note_chars" | "block_empty_turns"))
    {
        return Err(unknown_field_diagnostic());
    }
    if let Some(value) = object.get("echo_prefix") {
        serde_json::from_value::<String>(value.clone())
            .map_err(|_| field_type_diagnostic("echo_prefix", "use a string"))?;
    }
    if let Some(value) = object.get("max_note_chars") {
        serde_json::from_value::<usize>(value.clone())
            .map_err(|_| field_type_diagnostic("max_note_chars", "use a non-negative integer"))?;
    }
    if let Some(value) = object.get("block_empty_turns") {
        serde_json::from_value::<bool>(value.clone())
            .map_err(|_| field_type_diagnostic("block_empty_turns", "use true or false"))?;
    }
    let config = snapshot
        .section::<StarterTemplateConfig>(NAMESPACE)
        .map_err(|_| {
            ConfigDiagnostic::new(
                NAMESPACE,
                "",
                "invalid_section",
                "use only starter_template fields with valid value types",
            )
        })?
        .unwrap_or_default();
    config.validate_diagnostic()?;
    Ok(config)
}

fn read_config(snapshot: &ConfigSnapshot) -> CoreResult<StarterTemplateConfig> {
    read_config_diagnostic(snapshot)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

fn validate_candidate<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        match read_config_diagnostic(&payload.candidate) {
            Ok(_) => Ok(HookOutcome::Continue),
            Err(diagnostic) => {
                payload.rejection_reason = Some(diagnostic);
                Ok(HookOutcome::ShortCircuit)
            }
        }
    })
}

fn before_turn<'a>(
    scope: &'a Scope,
    payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let config = read_config(&scope.config())?;
        if config.block_empty_turns && payload.input.trim().is_empty() {
            payload.short_circuit_reply = Some(EMPTY_TURN_REPLY.to_string());
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}

/// Factory discovered by `rcode-build` from `[package.metadata.rcode]`.
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(StarterTemplateExtension))
}

/// Demonstrates a stateless extension with hot-reloadable configuration and one tool.
pub struct StarterTemplateExtension;

#[async_trait]
impl Extension for StarterTemplateExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "tool_runtime"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        read_config(&scope.config())?;
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, validate_candidate)?;
        scope
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, 0, before_turn)?;
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service::<ToolRegistry, _>(|| {
            Arc::new(ToolRegistry::new())
        });
        if !registry.is_registered(ECHO_NOTE_TOOL) {
            registry.register(Arc::new(EchoNoteTool))?;
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        scope.cancellation().cancelled().await;
        Ok(())
    }
}

/// A no-I/O tool that echoes one bounded note.
pub struct EchoNoteTool;

#[async_trait]
impl Tool for EchoNoteTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: ECHO_NOTE_TOOL.to_string(),
            description: "Echo a short note with the configured prefix.".to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "note".to_string(),
                    description: "Text to echo.".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "uppercase".to_string(),
                    description: "Whether to uppercase the echoed note.".to_string(),
                    param_type: ParamType::Boolean,
                    required: false,
                    default: Some(Value::Bool(false)),
                },
            ],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        mut args: Map<String, Value>,
    ) -> CoreResult<String> {
        let config = read_config(&scope.config())?;
        let note = match args.remove("note") {
            Some(Value::String(note)) => note,
            _ => return Err(tool_error("note must be a string")),
        };
        if note.chars().count() > config.max_note_chars {
            return Err(tool_error("note exceeds configured maximum length"));
        }
        let uppercase = match args.remove("uppercase") {
            None => false,
            Some(Value::Bool(uppercase)) => uppercase,
            _ => return Err(tool_error("uppercase must be a boolean")),
        };

        let mut output = String::with_capacity(config.echo_prefix.len().saturating_add(note.len()));
        output.push_str(&config.echo_prefix);
        if uppercase {
            for character in note.chars() {
                output.extend(character.to_uppercase());
            }
        } else {
            output.push_str(&note);
        }
        Ok(truncate_utf8(output, workspace_policy.max_output_bytes))
    }
}

fn tool_error(message: &str) -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: message.to_string(),
    }
}

fn truncate_utf8(mut output: String, max_output_bytes: usize) -> String {
    if output.len() > max_output_bytes {
        let mut end = max_output_bytes;
        while !output.is_char_boundary(end) {
            end -= 1;
        }
        output.truncate(end);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::{
        create_extension, StarterTemplateExtension, EMPTY_TURN_REPLY, ECHO_NOTE_TOOL, NAMESPACE,
    };
    use rcode_core::{
        CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigReloadStatus,
        ConfigValidationPayload, CoreError, EngineBuilder, Extension, HookOutcome,
        InMemoryCheckpointBackend, Scope, HOOK_CONFIG_VALIDATE,
    };
    use rcode_protocol::{
        hooks, FilePolicy, SessionId, ShellPolicy, ToolRegistry, TurnId, TurnInputHookPayload,
        WorkspacePolicy,
    };
    use serde_json::{json, Map, Value};
    use std::path::PathBuf;
    use std::sync::Arc;

    fn config_document(section: Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(NAMESPACE.to_string(), section);
        document
    }

    fn workspace_policy(max_output_bytes: usize) -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            workspace_root: PathBuf::new(),
            base_directory: None,
            default_timeout_ms: 1_000,
            max_output_bytes,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        }
    }

    fn tool_args(note: &str, uppercase: bool) -> Map<String, Value> {
        Map::from_iter([
            ("note".to_string(), Value::String(note.to_string())),
            ("uppercase".to_string(), Value::Bool(uppercase)),
        ])
    }

    fn turn_payload(input: &str) -> TurnInputHookPayload {
        TurnInputHookPayload {
            session_id: SessionId::new("session-test"),
            turn_id: TurnId::new("turn-test"),
            input: input.to_string(),
            short_circuit_reply: None,
        }
    }

    #[tokio::test]
    async fn factory_and_post_init_register_the_stateless_extension_and_visible_tool() {
        let extension = create_extension().unwrap();
        assert_eq!(extension.name(), "starter_template");
        assert!(extension.depends_on().is_empty());
        assert_eq!(extension.after(), &["config_loader", "tool_runtime"]);
        assert!(matches!(
            extension.checkpoint_participation(),
            CheckpointParticipation::Stateless
        ));

        let scope = Scope::new_root(ConfigDocument::new());
        extension.init(&scope).await.unwrap();
        extension.post_init(&scope).await.unwrap();
        let registry = scope.service::<ToolRegistry>().unwrap();
        assert!(registry.get(ECHO_NOTE_TOOL).is_some());
        assert!(registry.definitions(None).iter().any(|definition| {
            definition.name == ECHO_NOTE_TOOL
        }));
    }

    #[tokio::test]
    async fn echo_note_enforces_note_limit_and_utf8_output_budget() {
        let scope = Scope::new_root(config_document(json!({
            "echo_prefix": "🔔",
            "max_note_chars": 2,
            "block_empty_turns": true
        })));
        let extension = StarterTemplateExtension;
        extension.init(&scope).await.unwrap();
        extension.post_init(&scope).await.unwrap();
        let tool = scope
            .service::<ToolRegistry>()
            .unwrap()
            .get(ECHO_NOTE_TOOL)
            .unwrap();

        let truncated = tool
            .execute(&scope, &workspace_policy(6), tool_args("é🍰", false))
            .await
            .unwrap();
        assert_eq!(truncated, "🔔é");
        assert_eq!(truncated.len(), 6);

        let budget = 7;
        let truncated = tool
            .execute(&scope, &workspace_policy(budget), tool_args("é🍰", false))
            .await
            .unwrap();
        assert_eq!(truncated, "🔔é");
        assert_eq!(truncated.len(), 6);
        assert!(truncated.len() < budget);

        let uppercased = tool
            .execute(&scope, &workspace_policy(32), tool_args("ab", true))
            .await
            .unwrap();
        assert_eq!(uppercased, "🔔AB");

        let error = tool
            .execute(&scope, &workspace_policy(32), tool_args("猫犬鳥", false))
            .await
            .unwrap_err();
        match error {
            CoreError::External { message, .. } => {
                assert!(!message.contains("猫犬鳥"));
            }
            error => panic!("expected an external tool error, got {error}"),
        }
    }

    #[tokio::test]
    async fn before_turn_short_circuits_blank_input_and_preserves_continue_payload() {
        let scope = Scope::new_root(ConfigDocument::new());
        let extension = StarterTemplateExtension;
        extension.init(&scope).await.unwrap();

        let mut blank = turn_payload(" \n\t");
        let outcome = scope
            .hooks()
            .trigger(&hooks::SESSION_BEFORE_TURN, &scope, &mut blank)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::ShortCircuit);
        assert_eq!(blank.short_circuit_reply.as_deref(), Some(EMPTY_TURN_REPLY));

        let mut accepted = turn_payload("hello");
        accepted.short_circuit_reply = Some("leave this reply alone".to_string());
        let outcome = scope
            .hooks()
            .trigger(&hooks::SESSION_BEFORE_TURN, &scope, &mut accepted)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::Continue);
        assert_eq!(
            accepted.short_circuit_reply.as_deref(),
            Some("leave this reply alone")
        );
    }

    #[tokio::test]
    async fn config_validation_reports_independently_actionable_field_diagnostics() {
        let scope = Scope::new_root(ConfigDocument::new());
        let extension = StarterTemplateExtension;
        extension.init(&scope).await.unwrap();

        let invalid_cases = [
            (json!({ "max_note_chars": 0 }), "max_note_chars", "range"),
            (json!({ "echo_prefix": "x".repeat(65) }), "echo_prefix", "range"),
            (json!({ "echo_prefix": "sentinelleft\nsentinelright" }), "echo_prefix", "invalid_value"),
            (json!({ "echo_prefix": 7 }), "echo_prefix", "invalid_type"),
            (json!({ "max_note_chars": "many" }), "max_note_chars", "invalid_type"),
            (json!({ "block_empty_turns": "yes" }), "block_empty_turns", "invalid_type"),
            (json!({ "unexpected": true }), "", "unknown_field"),
            (json!("not-a-table"), "", "invalid_type"),
        ];
        for (section, field, code) in invalid_cases {
            let current = Scope::new_root(ConfigDocument::new()).config();
            let candidate = Scope::new_root(config_document(section)).config();
            let mut payload = ConfigValidationPayload {
                current,
                candidate,
                changed_sections: vec![NAMESPACE.to_string()],
                rejection_reason: None,
            };
            let outcome = scope
                .hooks()
                .trigger(&HOOK_CONFIG_VALIDATE, &scope, &mut payload)
                .await
                .unwrap();
            assert_eq!(outcome, HookOutcome::ShortCircuit);
            let diagnostic = payload.rejection_reason.expect("rejection diagnostic");
            assert_eq!(diagnostic.owner(), NAMESPACE);
            assert_eq!(diagnostic.field(), field);
            assert_eq!(diagnostic.code(), code);
            assert!(!diagnostic.guidance().is_empty());
            if field == "echo_prefix" && code == "invalid_value" {
                assert!(
                    !diagnostic.to_string().contains("sentinelleft")
                        && !diagnostic.to_string().contains("sentinelright"),
                    "diagnostic must not expose raw input fragments: {diagnostic}"
                );
            }
        }

        let current = Scope::new_root(ConfigDocument::new()).config();
        let candidate = Scope::new_root(ConfigDocument::new()).config();
        let mut payload = ConfigValidationPayload {
            current,
            candidate,
            changed_sections: Vec::new(),
            rejection_reason: None,
        };
        let outcome = scope
            .hooks()
            .trigger(&HOOK_CONFIG_VALIDATE, &scope, &mut payload)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::Continue);
        assert!(payload.rejection_reason.is_none());
    }

    #[tokio::test]
    async fn config_reload_is_value_free_and_changes_tool_and_hook_behavior() {
        let (scope, authority) = Scope::new_root_with_config_source(config_document(json!({
            "echo_prefix": "[old] ",
            "max_note_chars": 20,
            "block_empty_turns": false
        })));
        let extension = StarterTemplateExtension;
        extension.init(&scope).await.unwrap();
        extension.post_init(&scope).await.unwrap();
        scope.config_store().freeze_startup().unwrap();

        let invalid = config_document(json!({
            "echo_prefix": "private\nvalue",
            "max_note_chars": 20,
            "block_empty_turns": false
        }));
        match authority.propose_reload(&scope, invalid).await.unwrap_err() {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), NAMESPACE);
                assert_eq!(reason.field(), "echo_prefix");
                assert_eq!(reason.code(), "invalid_value");
                assert!(!reason.to_string().contains("private"));
            }
            error => panic!("expected a value-free reload rejection, got {error}"),
        }

        let tool = scope
            .service::<ToolRegistry>()
            .unwrap()
            .get(ECHO_NOTE_TOOL)
            .unwrap();
        let old_output = tool
            .execute(&scope, &workspace_policy(64), tool_args("still active", false))
            .await
            .unwrap();
        assert_eq!(old_output, "[old] still active");

        let mut blank_before_reload = turn_payload(" ");
        let outcome = scope
            .hooks()
            .trigger(&hooks::SESSION_BEFORE_TURN, &scope, &mut blank_before_reload)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::Continue);
        assert!(blank_before_reload.short_circuit_reply.is_none());

        let outcome = authority
            .propose_reload(
                &scope,
                config_document(json!({
                    "echo_prefix": "[new] ",
                    "max_note_chars": 4,
                    "block_empty_turns": true
                })),
            )
            .await
            .unwrap();
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        let new_output = tool
            .execute(&scope, &workspace_policy(64), tool_args("live", true))
            .await
            .unwrap();
        assert_eq!(new_output, "[new] LIVE");

        let mut blank = turn_payload(" ");
        let outcome = scope
            .hooks()
            .trigger(&hooks::SESSION_BEFORE_TURN, &scope, &mut blank)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::ShortCircuit);
        assert_eq!(blank.short_circuit_reply.as_deref(), Some(EMPTY_TURN_REPLY));
    }

    #[tokio::test]
    async fn engine_initializes_with_explicit_in_memory_backend_without_committing() {
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
        let engine = EngineBuilder::new()
            .register(StarterTemplateExtension)
            .unwrap()
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .build()
            .unwrap();
        engine
            .root_scope()
            .register_service::<dyn CheckpointBackend>(backend_service)
            .unwrap();

        engine.init().await.unwrap();
        let registry = engine.root_scope().service::<ToolRegistry>().unwrap();
        assert!(registry.get(ECHO_NOTE_TOOL).is_some());
        engine.shutdown().await.unwrap();
        assert_eq!(backend.latest_generation(), None);
    }

    #[tokio::test]
    async fn stateless_extension_is_omitted_from_graceful_checkpoint() {
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
        let engine = EngineBuilder::new()
            .register(StarterTemplateExtension)
            .unwrap()
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .build()
            .unwrap();
        engine
            .root_scope()
            .register_service::<dyn CheckpointBackend>(backend_service)
            .unwrap();

        engine.root_scope().request_shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(5), engine.run_lifecycle())
            .await
            .expect("stateless lifecycle must complete")
            .unwrap();
        assert!(engine
            .root_scope()
            .service::<ToolRegistry>()
            .unwrap()
            .get(ECHO_NOTE_TOOL)
            .is_some());

        let checkpoint = backend
            .load_latest()
            .await
            .unwrap()
            .expect("graceful shutdown must commit a generation");
        assert_eq!(checkpoint.generation, 1);
        assert!(checkpoint.participants.is_empty());
    }

}
