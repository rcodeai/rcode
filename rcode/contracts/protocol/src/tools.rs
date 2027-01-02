//! Structured JSON tool contract, thread-safe tool registry, and `ToolExecutor` service trait.
//!
//! Spec: PROTO-API-04, PROTO-INV-03, PROTO-DEC-01, PROTO-DEC-03

mod validation;
pub use validation::{validate_tool_description, ToolDefinitionError};

use crate::keys;
use crate::ToolCallRequest;
use crate::ToolCallResult;
use crate::ToolPresentationHandle;
use crate::ToolPresentationHints;
use crate::ToolResultDisplay;
use crate::WorkspacePolicy;
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// JSON-schema-compatible top-level parameter type.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParamType {
    String,
    Integer,
    Number,
    Boolean,
    Array,
    Object,
}

/// Declarative schema for one tool parameter.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParameterSpec {
    pub name: String,
    pub description: String,
    pub param_type: ParamType,
    pub required: bool,
    pub default: Option<Value>,
}

/// Tool schema exposed to LLM providers and the runtime validator.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Vec<ParameterSpec>,
    /// Optional raw JSON Schema override for complex nested parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_json_schema: Option<Value>,
}

/// Reserved optional framework argument accepted by every exposed tool.
///
/// Spec: PROTO-API-04
pub const BACKGROUND_TASK_ARGUMENT: &str = "bgtask";

/// Reserved top-level framework argument carrying the invocation intent phrase.
///
/// Spec: PROTO-API-04
pub const TOOL_DESCRIPTION_ARGUMENT: &str = "description";

/// Maximum number of Unicode scalar values in a supplied invocation description.
///
/// Spec: PROTO-API-04
pub const TOOL_DESCRIPTION_MAX_SCALARS: usize = 32;

/// Framework argument names reserved across every exposed tool.
///
/// Spec: PROTO-API-04
pub const RESERVED_TOOL_ARGUMENTS: &[&str] =
    &[TOOL_DESCRIPTION_ARGUMENT, BACKGROUND_TASK_ARGUMENT];

/// Reserved framework bridge tool name for mid-epoch explicit overlay additions.
///
/// This is dispatch machinery only; `ToolRegistry` never pre-registers it or encodes any
/// enable flag or extension policy (`PROTO-EXC-05`).
///
/// Spec: PROTO-API-04, PROTO-INV-07
pub const DYNAMIC_TOOL_BRIDGE_NAME: &str = "dynamic_tool";

/// JSON Schema for the reserved top-level `description` framework argument.
///
/// Spec: PROTO-API-04
pub fn tool_description_schema() -> Value {
    serde_json::json!({
        "type": "string",
        "description": "Very short single-line phrase stating intent, without explanation or repeating the command (max 32 characters).",
        "minLength": 1,
        "maxLength": TOOL_DESCRIPTION_MAX_SCALARS,
        "pattern": "\\S",
    })
}

/// JSON Schema for the reserved optional `bgtask` object argument.
///
/// Spec: PROTO-API-04
pub fn background_task_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "properties": {
            "id": {"type": "string", "minLength": 1, "pattern": "\\S"},
            "mode": {
                "type": "string",
                "enum": ["auto", "foreground", "background"],
                "default": "auto",
            },
            "policy": {
                "type": "string",
                "enum": ["always", "on_failure", "never"],
                "default": "always",
            },
        },
        "additionalProperties": false,
    })
}

fn ensure_root_properties(root: &mut serde_json::Map<String, Value>) -> &mut serde_json::Map<String, Value> {
    if !matches!(root.get("properties"), Some(Value::Object(_))) {
        root.insert(
            "properties".to_string(),
            Value::Object(serde_json::Map::new()),
        );
    }
    match root.get_mut("properties") {
        Some(Value::Object(properties)) => properties,
        _ => unreachable!("properties was just initialized as an object"),
    }
}

/// Projects the reserved optional `bgtask` argument onto a JSON Schema object.
///
/// The input schema is cloned and every non-framework constraint is preserved; the optional
/// `bgtask` property is added to the root object's `properties` idempotently.
///
/// Spec: PROTO-API-04
pub fn project_background_task_schema(schema: &Value) -> Value {
    let mut projected = schema.clone();
    let Some(root) = projected.as_object_mut() else {
        return projected;
    };
    ensure_root_properties(root)
        .entry(BACKGROUND_TASK_ARGUMENT.to_string())
        .or_insert_with(background_task_schema);
    projected
}

fn add_required_argument(root: &mut serde_json::Map<String, Value>, name: &str) {
    match root.get_mut("required") {
        Some(Value::Array(required)) => {
            if !required
                .iter()
                .any(|entry| entry.as_str() == Some(name))
            {
                required.push(Value::String(name.to_string()));
            }
        }
        Some(_) => {}
        None => {
            root.insert(
                "required".to_string(),
                Value::Array(vec![Value::String(name.to_string())]),
            );
        }
    }
}

/// Projects both reserved framework arguments (`description` and `bgtask`) onto a JSON Schema
/// object while preserving every non-framework constraint.
///
/// Projection is idempotent: existing framework properties are preserved and the root `required`
/// list never gains duplicate entries. When `description_required` is true, the root `required`
/// list includes `description`; an existing `description` requirement is always preserved so
/// re-projecting an already emitted provider schema does not weaken it.
///
/// Spec: PROTO-API-04
pub fn project_tool_schema(schema: &Value, description_required: bool) -> Value {
    let mut projected = schema.clone();
    let Some(root) = projected.as_object_mut() else {
        return projected;
    };
    {
        let properties = ensure_root_properties(root);
        properties
            .entry(TOOL_DESCRIPTION_ARGUMENT.to_string())
            .or_insert_with(tool_description_schema);
        properties
            .entry(BACKGROUND_TASK_ARGUMENT.to_string())
            .or_insert_with(background_task_schema);
    }
    if description_required {
        add_required_argument(root, TOOL_DESCRIPTION_ARGUMENT);
    }
    projected
}

fn generated_tool_schema(definition: &ToolDefinition) -> Value {
    let mut properties = serde_json::Map::with_capacity(definition.parameters.len());
    let mut required = Vec::new();
    for parameter in &definition.parameters {
        let mut property = serde_json::Map::with_capacity(4);
        property.insert(
            "type".to_string(),
            Value::String(parameter_type_name(&parameter.param_type).to_string()),
        );
        property.insert(
            "description".to_string(),
            Value::String(parameter.description.clone()),
        );
        if let Some(default) = &parameter.default {
            property.insert("default".to_string(), default.clone());
        }
        properties.insert(parameter.name.clone(), Value::Object(property));
        if parameter.required {
            required.push(Value::String(parameter.name.clone()));
        }
    }
    let mut schema = serde_json::Map::with_capacity(3);
    schema.insert("type".to_string(), Value::String("object".to_string()));
    schema.insert("properties".to_string(), Value::Object(properties));
    if !required.is_empty() {
        schema.insert("required".to_string(), Value::Array(required));
    }
    Value::Object(schema)
}

fn parameter_type_name(param_type: &ParamType) -> &'static str {
    match param_type {
        ParamType::String => "string",
        ParamType::Integer => "integer",
        ParamType::Number => "number",
        ParamType::Boolean => "boolean",
        ParamType::Array => "array",
        ParamType::Object => "object",
    }
}

/// Builds the provider-facing JSON Schema for one tool definition.
///
/// Both the generated `ParameterSpec` schema and a `raw_json_schema` override are projected with
/// the reserved top-level `description` and optional `bgtask` framework arguments while preserving
/// all non-framework constraints. An already-projected `description` requirement is preserved.
///
/// Spec: PROTO-API-04, LLM-API-03
pub fn tool_json_schema(definition: &ToolDefinition) -> Value {
    let schema = match &definition.raw_json_schema {
        Some(raw) => raw.clone(),
        None => generated_tool_schema(definition),
    };
    project_tool_schema(&schema, false)
}

fn declares_reserved_argument(definition: &ToolDefinition) -> bool {
    if definition
        .parameters
        .iter()
        .any(|parameter| RESERVED_TOOL_ARGUMENTS.contains(&parameter.name.as_str()))
    {
        return true;
    }
    let Some(schema) = &definition.raw_json_schema else {
        return false;
    };
    let Some(root) = schema.as_object() else {
        return false;
    };
    root.get("properties")
        .and_then(Value::as_object)
        .is_some_and(|properties| {
            RESERVED_TOOL_ARGUMENTS
                .iter()
                .any(|name| properties.contains_key(*name))
        })
        || root
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|required| {
                required.iter().any(|name| {
                    name.as_str()
                        .is_some_and(|name| RESERVED_TOOL_ARGUMENTS.contains(&name))
                })
            })
}

enum ExecutableDefinitionError {
    Invalid,
    UnsafeProjection(validation::UnsafeProjection),
}

impl ExecutableDefinitionError {
    fn into_core_error(self) -> CoreError {
        match self {
            Self::Invalid => invalid_tool_definition_error(),
            Self::UnsafeProjection(unsafe_projection) => reservation_error(format!(
                "invalid tool definition: unsafe framework projection: keyword '{}' at {}",
                unsafe_projection.keyword(),
                unsafe_projection.path()
            )),
        }
    }
}

pub(crate) fn validate_executable_definition(
    definition: &ToolDefinition,
) -> CoreResult<()> {
    if definition.validate().is_err() || declares_reserved_argument(definition) {
        return Err(ExecutableDefinitionError::Invalid.into_core_error());
    }
    validation::validate_framework_projection(definition)
        .map_err(|projection| ExecutableDefinitionError::UnsafeProjection(projection).into_core_error())
}

fn valid_executable_definition(definition: &ToolDefinition) -> bool {
    validate_executable_definition(definition).is_ok()
}

/// Executable tool implementation registered by official or user extensions.
///
/// Spec: PROTO-API-04
#[async_trait::async_trait]
pub trait Tool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    /// Returns this tool's definition for the caller's scope. Defaults to [`Tool::definition`].
    /// Implementations must not retain the caller scope.
    ///
    /// Spec: PROTO-API-04
    fn definition_scoped(&self, _scope: &Scope) -> ToolDefinition {
        self.definition()
    }
    /// Whether every model invocation of this tool must carry a validated top-level
    /// `description` intent phrase. Defaults to optional.
    ///
    /// Spec: PROTO-API-04
    fn requires_description(&self) -> bool {
        false
    }
    /// Whether the Auto background transfer deadline continues to run while a user approval is
    /// pending. Defaults to `true`; opt-out tools suspend Auto while pending. Delegating calls use
    /// the target tool's policy.
    ///
    /// Spec: PROTO-API-04
    fn auto_during_approval(&self) -> bool {
        true
    }
    /// Declares display-only presentation hints for one invocation; undeclared tools use the
    /// generic collapsible projection.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints::default()
    }
    /// Executes the tool. `workspace_policy` is the caller-captured effective policy snapshot for
    /// this call, supplied explicitly by the executor; the `Scope` remains the source from which
    /// that live policy was captured and the source for cancellation, agent context, turn state,
    /// and services, but the snapshot itself is passed separately rather than read again here.
    ///
    /// Spec: PROTO-API-04
    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: serde_json::Map<String, Value>,
    ) -> CoreResult<String>;
    fn output_is_error(&self, _output: &str) -> bool { false }
    fn output_truncated(&self, _output: &str) -> bool { false }
    fn preserve_output(&self, _output: &str) -> bool { false }
    /// Executes the tool while observing the explicit per-invocation presentation handle.
    ///
    /// The default delegates unchanged to [`Tool::execute`] and ignores the handle.
    ///
    /// Spec: PROTO-API-13
    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: serde_json::Map<String, Value>,
        _presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute(scope, workspace_policy, args).await
    }
    /// Executes with an optional executor-bound MCP invocation route binding.
    ///
    /// The default delegates unchanged to [`Tool::execute_presented`] and ignores `route_binding`.
    /// Spec: PROTO-API-04
    async fn execute_with_route(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: serde_json::Map<String, Value>,
        presentation: ToolPresentationHandle,
        _route_binding: Option<crate::McpInvocationBinding>,
    ) -> CoreResult<String> {
        self.execute_presented(scope, workspace_policy, args, presentation).await
    }
    /// Renders deterministic display-only result hints from the original assistant call, the
    /// validated canonical tool result after hooks and output limits, the optional accepted
    /// provider display object, and the framework's persisted rewrite flag for this invocation.
    ///
    /// The default returns `None`, meaning no result frame is rendered. Implementations must be
    /// pure display projection: never re-execute the tool, never mutate execution state, and
    /// never read bridge output as Markdown. Empty returns produce no frame; the shared protocol
    /// projection bounds Markdown and sanitizes the advisory line hint and header suffix.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&serde_json::Map<String, serde_json::Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        None
    }

    /// Returns this provider's optional stable display identity for replay verification.
    ///
    /// A nonempty stable ID lets persisted display metadata prove that a saved provider display
    /// object still belongs to the currently resolved visible provider. The default returns
    /// `None` and is recorded as absent; saved provider extras are never replayed without a
    /// matching stable ID.
    ///
    /// Spec: PROTO-API-13
    fn display_id(&self) -> Option<&str> {
        None
    }
}

fn valid_definition_for_name(name: &str, definition: ToolDefinition) -> Option<ToolDefinition> {
    if definition.name != name || !valid_executable_definition(&definition) {
        return None;
    }
    Some(definition)
}

fn current_valid_definition(name: &str, tool: &dyn Tool) -> Option<ToolDefinition> {
    valid_definition_for_name(name, tool.definition())
}

fn current_valid_scoped_definition(
    name: &str,
    tool: &dyn Tool,
    scope: &Scope,
) -> Option<ToolDefinition> {
    valid_definition_for_name(name, tool.definition_scoped(scope))
}

/// Allowlist policy for one scoped overlay tool addition (`PROTO-INV-02`).
///
/// Spec: PROTO-API-04, PROTO-INV-07
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OverlayAllowlistMode {
    /// Overlaid additions MUST satisfy effective `AgentContextState::allowed_tools` when
    /// `Some(...)`.
    #[default]
    RequireAllowlist,
}

/// One scoped tool addition in a [`ToolOverlay`].
///
/// `origin` is a nonempty diagnostic label and never a secret. `Debug` redacts the tool handle.
///
/// Spec: PROTO-API-04, PROTO-INV-07
#[derive(Clone)]
pub struct ToolOverlayEntry {
    /// Overlaid callable handle.
    pub tool: Arc<dyn Tool>,
    /// Nonempty diagnostic origin label; never a secret.
    pub origin: String,
    /// Allowlist policy enforced for this addition.
    pub allowlist_mode: OverlayAllowlistMode,
}

impl fmt::Debug for ToolOverlayEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolOverlayEntry")
            .field("tool", &"<redacted tool>")
            .field("origin", &self.origin)
            .field("allowlist_mode", &self.allowlist_mode)
            .finish()
    }
}

/// Composable non-wire per-scope tool delta carrying local additions and hides.
///
/// Stored under `keys::TOOL_OVERLAY`. Public construction and mutation use [`ToolOverlay::new`]
/// and the local mutators; mutations on one scope use `Scope::update_local`, while
/// [`ToolOverlay::merge_inherited`] folds Core's ordered ancestor values root-to-self.
///
/// Spec: PROTO-API-02, PROTO-API-04, PROTO-INV-07
#[derive(Debug, Clone, Default)]
pub struct ToolOverlay {
    add: BTreeMap<String, ToolOverlayEntry>,
    hide: HashSet<String>,
}

impl ToolOverlay {
    /// Creates an empty overlay.
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates a nonempty `origin` and executable definition, then adds or replaces a local
    /// overlay entry under the tool's declared name with [`OverlayAllowlistMode::RequireAllowlist`].
    ///
    /// Never mutates the global `ToolRegistry`.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn insert(&mut self, origin: impl Into<String>, tool: Arc<dyn Tool>) -> CoreResult<()> {
        let origin = origin.into();
        if origin.trim().is_empty() {
            return Err(reservation_error(
                "tool overlay origin must not be empty".to_string(),
            ));
        }
        let definition = tool.definition();
        validate_executable_definition(&definition)?;
        self.add.insert(
            definition.name,
            ToolOverlayEntry {
                tool,
                origin,
                allowlist_mode: OverlayAllowlistMode::RequireAllowlist,
            },
        );
        Ok(())
    }

    /// Removes a locally added entry by name without affecting base registry entries or ancestor
    /// overlays.
    pub fn remove_local(&mut self, name: &str) -> Option<Arc<dyn Tool>> {
        self.add.remove(name).map(|entry| entry.tool)
    }

    /// Adds `name` to this scope's hidden set.
    ///
    /// Hidden names remain blocked for discovery and execution on this scope and all descendants.
    pub fn hide(&mut self, name: impl Into<String>) {
        self.hide.insert(name.into());
    }

    /// Removes `name` from this node's local hidden set only; never clears an ancestor hide.
    pub fn unhide_local(&mut self, name: &str) {
        self.hide.remove(name);
    }

    /// Folds `keys::TOOL_OVERLAY` local values along the scope lineage root-to-self.
    ///
    /// Ancestor hide sets union monotonically (a descendant can never unhide an ancestor-hidden
    /// tool) and closer additions override earlier non-hidden additions. Parent values are never
    /// mutated.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn merge_inherited(scope: &Scope) -> CoreResult<ToolOverlay> {
        let overlays = scope.get_ordered_local_values(&keys::TOOL_OVERLAY)?;
        let mut merged = ToolOverlay::new();
        for overlay in overlays {
            merged.hide.extend(overlay.hide);
            for (name, entry) in overlay.add {
                merged.add.insert(name, entry);
            }
        }
        Ok(merged)
    }

    /// Whether `name` is blocked by the merged hidden set.
    pub fn is_hidden(&self, name: &str) -> bool {
        self.hide.contains(name)
    }

    /// Deterministic ascending iteration over added entries not shadowed by `hide`.
    pub fn added(&self) -> impl Iterator<Item = (&str, &ToolOverlayEntry)> + '_ {
        self.add
            .iter()
            .filter(|(name, _)| !self.hide.contains(name.as_str()))
            .map(|(name, entry)| (name.as_str(), entry))
    }

    fn added_entry(&self, name: &str) -> Option<&ToolOverlayEntry> {
        if self.hide.contains(name) {
            return None;
        }
        self.add.get(name)
    }
}

/// Immutable cache-epoch pre-hook wire snapshot for one agent and resolved target.
///
/// Binds `epoch_id`, the sampled [`ToolRegistry::generation`], and an ascending-sorted immutable
/// `Vec<ToolDefinition>` baseline. Constructed only through [`ToolCacheEpoch::new`].
///
/// Spec: PROTO-API-02, PROTO-API-04, PROTO-INV-07
#[derive(Clone, Debug)]
pub struct ToolCacheEpoch {
    epoch_id: u64,
    registry_generation: u64,
    definitions: Vec<ToolDefinition>,
}

impl ToolCacheEpoch {
    /// Validates every definition, rejects duplicate tool names, and sorts ascending by name.
    ///
    /// Accepts both executable definitions and provider-projected wire definitions whose
    /// framework `description`/`bgtask` fields were added by [`tool_json_schema`]. Performs no
    /// I/O and never mutates a registry.
    pub fn new(
        epoch_id: u64,
        registry_generation: u64,
        mut definitions: Vec<ToolDefinition>,
    ) -> CoreResult<Self> {
        {
            let mut names = HashSet::with_capacity(definitions.len());
            for definition in &definitions {
                if !valid_epoch_definition(definition) {
                    return Err(invalid_tool_definition_error());
                }
                if !names.insert(definition.name.as_str()) {
                    return Err(reservation_error(
                        "duplicate tool name in tool cache epoch".to_string(),
                    ));
                }
            }
        }
        definitions.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(Self {
            epoch_id,
            registry_generation,
            definitions,
        })
    }

    /// Runtime-assigned epoch identity for the agent/target pair.
    pub fn epoch_id(&self) -> u64 {
        self.epoch_id
    }

    /// [`ToolRegistry::generation`] sampled when the baseline was captured.
    pub fn registry_generation(&self) -> u64 {
        self.registry_generation
    }

    /// Immutable ascending-sorted pre-hook wire baseline for `LlmRequest.tools`.
    pub fn definitions(&self) -> &[ToolDefinition] {
        &self.definitions
    }

    /// Whether the baseline pins `name`.
    pub fn contains_name(&self, name: &str) -> bool {
        self.definitions
            .binary_search_by(|definition| definition.name.as_str().cmp(name))
            .is_ok()
    }
}

pub(crate) fn valid_epoch_definition(definition: &ToolDefinition) -> bool {
    if validate_executable_definition(definition).is_ok() {
        return true;
    }
    // Provider-facing definitions carry the projected framework fields in `raw_json_schema`
    // while `parameters` still describes only the executable arguments. Verify the pinned
    // framework fields are exactly canonical (including description requiredness), validate the
    // underlying executable definition, and confirm canonical reprojection reproduces the
    // pinned schema byte-for-value.
    let Some(raw) = definition.raw_json_schema.as_ref() else {
        return false;
    };
    let Some(raw_object) = raw.as_object() else {
        return false;
    };
    let Some(properties) = raw_object.get("properties").and_then(Value::as_object) else {
        return false;
    };
    let canonical_description = tool_description_schema();
    let canonical_bgtask = background_task_schema();
    if properties.get(TOOL_DESCRIPTION_ARGUMENT) != Some(&canonical_description)
        || properties.get(BACKGROUND_TASK_ARGUMENT) != Some(&canonical_bgtask)
    {
        return false;
    }
    let mut underlying = raw_object.clone();
    let Some(underlying_properties) = underlying.get_mut("properties").and_then(Value::as_object_mut)
    else {
        return false;
    };
    underlying_properties.remove(TOOL_DESCRIPTION_ARGUMENT);
    underlying_properties.remove(BACKGROUND_TASK_ARGUMENT);
    let description_required = match underlying.get("required") {
        Some(Value::Array(required)) => required
            .iter()
            .any(|entry| entry.as_str() == Some(TOOL_DESCRIPTION_ARGUMENT)),
        Some(_) => return false,
        None => false,
    };
    if let Some(Value::Array(required)) = underlying.get_mut("required") {
        required.retain(|entry| entry.as_str() != Some(TOOL_DESCRIPTION_ARGUMENT));
        if required
            .iter()
            .any(|entry| entry.as_str() == Some(BACKGROUND_TASK_ARGUMENT))
        {
            return false;
        }
    }
    let underlying_schema = Value::Object(underlying);
    let candidate = ToolDefinition {
        raw_json_schema: Some(underlying_schema.clone()),
        ..definition.clone()
    };
    if validate_executable_definition(&candidate).is_err() {
        return false;
    }
    project_tool_schema(&underlying_schema, description_required) == *raw
}

/// Visibility of a callable tool registration for future registry lookups.
///
/// Spec: PROTO-API-04, PROTO-INV-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolVisibility {
    /// Returned by `get`/`list`/`definitions` and callable by future tool calls.
    Visible,
    /// Registered but omitted from every lookup; calls that already resolved the tool continue.
    Hidden,
}

/// Opaque, registry-lifetime ownership handle returned by [`ToolRegistry::reserve`].
///
/// A reservation is meaningful only to the registry that created it. Cloning or dropping the
/// handle never releases the reservation, which lives for the registry's lifetime.
///
/// Spec: PROTO-API-04, PROTO-INV-03
#[derive(Debug, Clone)]
pub struct ToolReservation {
    name: String,
    registry: Arc<RegistryToken>,
}

/// Cloneable capability token bound to its registry and one unique process-lifetime
/// registration generation.
///
/// Dropping the token does not unregister the tool. Only the token that owns the current
/// generation can unregister or replace that entry.
///
/// Spec: PROTO-API-04, PROTO-INV-03, PROTO-INV-07
#[derive(Debug, Clone)]
pub struct ToolRegistration {
    name: String,
    generation: u64,
    registry: Arc<RegistryToken>,
}

/// Private registry identity; possession of the matching `Arc` proves reservation ownership.
#[derive(Debug, Default)]
struct RegistryToken {
    // Non-zero-sized identity so distinct registries always own distinct `Arc` pointers.
    _identity: u8,
}

#[derive(Default)]
struct RegistryState {
    reservations: HashSet<String>,
    tools: HashMap<String, RegisteredTool>,
    generation: u64,
}

struct RegisteredTool {
    tool: Arc<dyn Tool>,
    visibility: ToolVisibility,
    /// Process-lifetime registration generation for dynamic registrations; `None` for
    /// reservation-owned or ordinary `register` entries.
    registration_generation: Option<u64>,
}

static NEXT_REGISTRATION_GENERATION: AtomicU64 = AtomicU64::new(1);

fn next_registration_generation() -> CoreResult<u64> {
    NEXT_REGISTRATION_GENERATION
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .map_err(|_| CoreError::LimitExceeded {
            resource: "tool registration generation".to_string(),
            limit: usize::MAX,
        })
}

fn bump_mutation_generation(state: &mut RegistryState) {
    state.generation = state.generation.saturating_add(1);
}

fn duplicate_tool_name(name: &str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: format!("duplicate tool name: {name}"),
    }
}

fn reservation_error(message: String) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message,
    }
}

fn invalid_tool_definition_error() -> CoreError {
    reservation_error("invalid tool definition".to_string())
}

/// Thread-safe tool name → implementation registry with registry-lifetime name reservations and
/// per-registration visibility.
///
/// Spec: PROTO-API-04, PROTO-INV-03, PROTO-DEC-03
#[derive(Default)]
pub struct ToolRegistry {
    token: Arc<RegistryToken>,
    state: RwLock<RegistryState>,
}

impl ToolRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> RwLockReadGuard<'_, RegistryState> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, RegistryState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reserves `name` for exclusive lifetime ownership by the returned handle. A reservation
    /// claims the name even when it has no callable tool. Fails (without overwriting) if `name`
    /// is already reserved or registered.
    pub fn reserve(&self, name: &str) -> CoreResult<ToolReservation> {
        let mut state = self.write();
        if state.reservations.contains(name) || state.tools.contains_key(name) {
            return Err(duplicate_tool_name(name));
        }
        state.reservations.insert(name.to_string());
        Ok(ToolReservation {
            name: name.to_string(),
            registry: Arc::clone(&self.token),
        })
    }

    /// Registers an unreserved tool as visible. Samples and validates its definition once
    /// outside registry locks; failures leave the registry unchanged.
    pub fn register(&self, tool: Arc<dyn Tool>) -> CoreResult<()> {
        let name = {
            let definition = tool.definition();
            validate_executable_definition(&definition)?;
            definition.name
        };
        let mut state = self.write();
        if state.reservations.contains(&name) || state.tools.contains_key(&name) {
            return Err(duplicate_tool_name(&name));
        }
        state.tools.insert(
            name,
            RegisteredTool {
                tool,
                visibility: ToolVisibility::Visible,
                registration_generation: None,
            },
        );
        bump_mutation_generation(&mut state);
        Ok(())
    }

    /// Registers the sole callable tool for a name reserved through `reservation`. Samples and
    /// validates its definition once outside registry locks; the definition name MUST match the
    /// reservation. Failures leave the reservation and callable registrations unchanged.
    pub fn register_reserved(
        &self,
        reservation: &ToolReservation,
        tool: Arc<dyn Tool>,
        visibility: ToolVisibility,
    ) -> CoreResult<()> {
        if !Arc::ptr_eq(&reservation.registry, &self.token) {
            return Err(reservation_error(
                "tool reservation is not owned by this registry".to_string(),
            ));
        }
        let definition_name = {
            let definition = tool.definition();
            validate_executable_definition(&definition)?;
            definition.name
        };
        if definition_name != reservation.name {
            return Err(reservation_error(
                "tool definition name does not match reservation".to_string(),
            ));
        }
        let mut state = self.write();
        if !state.reservations.contains(reservation.name.as_str()) {
            return Err(reservation_error(
                "tool name is not reserved by this registry".to_string(),
            ));
        }
        if state.tools.contains_key(reservation.name.as_str()) {
            return Err(duplicate_tool_name(&reservation.name));
        }
        state.tools.insert(
            reservation.name.clone(),
            RegisteredTool {
                tool,
                visibility,
                registration_generation: None,
            },
        );
        bump_mutation_generation(&mut state);
        Ok(())
    }

    /// Changes visibility for future lookups of the callable tool bound through `reservation`.
    /// Fails for a foreign reservation or a reservation-only name (no callable registration).
    /// Handles already returned by `get` and calls already executing are unaffected.
    pub fn set_visibility(
        &self,
        reservation: &ToolReservation,
        visibility: ToolVisibility,
    ) -> CoreResult<()> {
        self.set_visibility_batch(&[(reservation, visibility)])
    }

    /// Atomically applies visibility updates for multiple reserved callable registrations.
    ///
    /// Under one registry write lock, every entry is validated (registry ownership, existing
    /// callable registration, unique names) before any update is committed; if any entry is
    /// invalid, no visibility changes are applied. A successful call is one atomic visibility
    /// transition for concurrent `get`/`list`/`definitions` observers. Already-returned
    /// `Arc<dyn Tool>` handles and calls already executing are unaffected. Duplicate names within
    /// `updates` are rejected; an empty slice is a no-op.
    pub fn set_visibility_batch(
        &self,
        updates: &[(&ToolReservation, ToolVisibility)],
    ) -> CoreResult<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut state = self.write();
        let mut seen: HashSet<&str> = HashSet::with_capacity(updates.len());
        for (reservation, _) in updates {
            if !Arc::ptr_eq(&reservation.registry, &self.token) {
                return Err(reservation_error(
                    "tool reservation is not owned by this registry".to_string(),
                ));
            }
            if !state.reservations.contains(reservation.name.as_str()) {
                return Err(reservation_error(
                    "tool name is not reserved by this registry".to_string(),
                ));
            }
            if !state.tools.contains_key(reservation.name.as_str()) {
                return Err(reservation_error(
                    "no callable tool registered for reserved name".to_string(),
                ));
            }
            if !seen.insert(reservation.name.as_str()) {
                return Err(duplicate_tool_name(&reservation.name));
            }
        }
        for (reservation, visibility) in updates {
            if let Some(registered) = state.tools.get_mut(reservation.name.as_str()) {
                registered.visibility = *visibility;
            }
        }
        bump_mutation_generation(&mut state);
        Ok(())
    }

    /// Registers an unreserved visible tool under a fresh process-lifetime generation token.
    ///
    /// Samples and validates the definition outside registry locks; duplicate, reserved, or
    /// invalid definitions fail without changing the registry.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn register_dynamic(&self, tool: Arc<dyn Tool>) -> CoreResult<ToolRegistration> {
        let definition = tool.definition();
        validate_executable_definition(&definition)?;
        let name = definition.name;
        let mut state = self.write();
        if state.reservations.contains(&name) || state.tools.contains_key(&name) {
            return Err(duplicate_tool_name(&name));
        }
        let generation = next_registration_generation()?;
        state.tools.insert(
            name.clone(),
            RegisteredTool {
                tool,
                visibility: ToolVisibility::Visible,
                registration_generation: Some(generation),
            },
        );
        bump_mutation_generation(&mut state);
        Ok(ToolRegistration {
            name,
            generation,
            registry: Arc::clone(&self.token),
        })
    }

    /// Removes the entry matching this exact registry and generation token, freeing its name.
    ///
    /// In-flight `Arc<dyn Tool>` handles remain usable and the retired handle drops outside
    /// registry locks.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn unregister(&self, registration: &ToolRegistration) -> CoreResult<()> {
        if !Arc::ptr_eq(&registration.registry, &self.token) {
            return Err(reservation_error(
                "tool registration is not owned by this registry".to_string(),
            ));
        }
        let mut state = self.write();
        let matches = state
            .tools
            .get(registration.name.as_str())
            .is_some_and(|entry| entry.registration_generation == Some(registration.generation));
        if !matches {
            return Err(reservation_error(
                "tool registration token is stale or owns no dynamic entry".to_string(),
            ));
        }
        let retired = state.tools.remove(registration.name.as_str());
        bump_mutation_generation(&mut state);
        drop(state);
        drop(retired);
        Ok(())
    }

    /// Validates a replacement tool outside locks, swaps it atomically for the exact token-owned
    /// entry, advances the generation, invalidates the old token, and returns a fresh token.
    ///
    /// The new definition's name must match the existing entry. Failures leave the existing
    /// entry and token unchanged; the retired handle drops outside registry locks.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn replace(
        &self,
        registration: &ToolRegistration,
        tool: Arc<dyn Tool>,
    ) -> CoreResult<ToolRegistration> {
        if !Arc::ptr_eq(&registration.registry, &self.token) {
            return Err(reservation_error(
                "tool registration is not owned by this registry".to_string(),
            ));
        }
        let definition = tool.definition();
        validate_executable_definition(&definition)?;
        let definition_name = definition.name;
        let mut state = self.write();
        let Some(existing) = state.tools.get(registration.name.as_str()) else {
            return Err(reservation_error(
                "tool registration token is stale or owns no dynamic entry".to_string(),
            ));
        };
        if existing.registration_generation != Some(registration.generation) {
            return Err(reservation_error(
                "tool registration token is stale or owns no dynamic entry".to_string(),
            ));
        }
        if definition_name != registration.name {
            return Err(reservation_error(
                "tool definition name does not match registration".to_string(),
            ));
        }
        let generation = next_registration_generation()?;
        let retired = {
            let entry = state
                .tools
                .get_mut(registration.name.as_str())
                .expect("entry was verified above");
            entry.registration_generation = Some(generation);
            std::mem::replace(&mut entry.tool, tool)
        };
        bump_mutation_generation(&mut state);
        drop(state);
        drop(retired);
        Ok(ToolRegistration {
            name: registration.name.clone(),
            generation,
            registry: Arc::clone(&self.token),
        })
    }

    /// Monotonic non-wrapping mutation counter bumped by successful registrations,
    /// reservations' callable bindings, dynamic registrations, unregistrations, replacements,
    /// and visibility changes (non-empty batches only).
    ///
    /// Spec: PROTO-API-04, PROTO-INV-07
    pub fn generation(&self) -> u64 {
        self.read().generation
    }

    /// Whether `name` has a callable registration, regardless of visibility.
    pub fn is_registered(&self, name: &str) -> bool {
        self.read().tools.contains_key(name)
    }

    /// Whether `name` is reserved, regardless of whether it has a callable registration.
    pub fn is_reserved(&self, name: &str) -> bool {
        self.read().reservations.contains(name)
    }

    /// Clones a visible callable handle under the registry lock; callbacks run after it is
    /// released.
    fn visible_tool(&self, name: &str) -> Option<Arc<dyn Tool>> {
        let state = self.read();
        let registered = state.tools.get(name)?;
        (registered.visibility == ToolVisibility::Visible).then(|| Arc::clone(&registered.tool))
    }

    /// Clones the visible tools selected by `allowlist` under one read snapshot, sorted by
    /// registered name; dynamic callbacks run after the lock is released.
    fn visible_tools(&self, allowlist: Option<&[String]>) -> Vec<(String, Arc<dyn Tool>)> {
        let mut tools: Vec<(String, Arc<dyn Tool>)> = {
            let state = self.read();
            state
                .tools
                .iter()
                .filter(|(_, registered)| registered.visibility == ToolVisibility::Visible)
                .filter(|(name, _)| match allowlist {
                    Some(allowed) => allowed.iter().any(|entry| entry == *name),
                    None => true,
                })
                .map(|(name, registered)| (name.clone(), Arc::clone(&registered.tool)))
                .collect()
        };
        tools.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        tools
    }

    /// Looks up a visible callable tool by name; hidden, reservation-only, and currently invalid
    /// or name-mismatched dynamic definitions yield `None`.
    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        let tool = self.visible_tool(name)?;
        current_valid_definition(name, tool.as_ref())?;
        Some(tool)
    }

    /// Samples and validates the visible tool's current definition outside registry locks,
    /// returning that exact descriptor snapshot with its tool handle; invalid or name-mismatched
    /// definitions yield `None`.
    pub fn get_with_definition(
        &self,
        name: &str,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        let tool = self.visible_tool(name)?;
        let definition = current_valid_definition(name, tool.as_ref())?;
        Some((tool, definition))
    }

    /// Lists only visible callable registrations whose current definitions are valid and match
    /// their registered names, in deterministic ascending order.
    pub fn list(&self) -> Vec<String> {
        self.visible_tools(None)
            .into_iter()
            .filter_map(|(name, tool)| {
                current_valid_definition(&name, tool.as_ref()).map(|_| name)
            })
            .collect()
    }

    /// Lists visible registered names in ascending order without sampling definitions or
    /// invoking tool callbacks; hidden and reserved-only names are omitted.
    ///
    /// Spec: PROTO-API-04
    pub fn public_names(&self) -> Vec<String> {
        let mut names: Vec<String> = {
            let state = self.read();
            state
                .tools
                .iter()
                .filter(|(_, registered)| registered.visibility == ToolVisibility::Visible)
                .map(|(name, _)| name.clone())
                .collect()
        };
        names.sort_unstable();
        names
    }

    /// Returns exact current valid definitions for visible registrations, filtered by an
    /// optional allowlist (used for narrowed subagent scopes) and ordered by tool name.
    ///
    /// Provider-facing definitions whose tool declares `requires_description` carry the projected
    /// schema with `description` in the root `required` list so later dialect serialization
    /// preserves requiredness. Executable definition lookups (`get_with_definition`) stay raw.
    pub fn definitions(&self, allowlist: Option<&[String]>) -> Vec<ToolDefinition> {
        self.visible_tools(allowlist)
            .into_iter()
            .filter_map(|(name, tool)| {
                let definition = current_valid_definition(&name, tool.as_ref())?;
                Some(provider_definition(definition, tool.requires_description()))
            })
            .collect()
    }

    /// Samples and validates the visible tool's current scoped definition once outside registry
    /// locks, returning that exact descriptor snapshot with its tool handle; invalid or
    /// name-mismatched definitions yield `None`.
    ///
    /// Spec: PROTO-API-04
    pub fn get_with_definition_scoped(
        &self,
        scope: &Scope,
        name: &str,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        let tool = self.visible_tool(name)?;
        let definition = current_valid_scoped_definition(name, tool.as_ref(), scope)?;
        Some((tool, definition))
    }

    /// Returns exact current valid scoped definitions for visible registrations, filtered by an
    /// optional allowlist and ordered by tool name.
    ///
    /// Samples each candidate's `definition_scoped(scope)` once outside registry locks and
    /// applies the same provider projection as [`ToolRegistry::definitions`].
    ///
    /// Spec: PROTO-API-04
    pub fn definitions_scoped(
        &self,
        scope: &Scope,
        allowlist: Option<&[String]>,
    ) -> Vec<ToolDefinition> {
        self.visible_tools(allowlist)
            .into_iter()
            .filter_map(|(name, tool)| {
                let definition = current_valid_scoped_definition(&name, tool.as_ref(), scope)?;
                Some(provider_definition(definition, tool.requires_description()))
            })
            .collect()
    }

    /// Resolves the effective tool and one sampled scoped definition for discovery and execution.
    ///
    /// Applies live overlay hides, optional allowlist exclusions, and the single override rule:
    /// an unreserved explicit `overlay.add` entry overrides a base registration, while an overlay
    /// addition can never shadow a reserved built-in name. Samples the candidate's
    /// `definition_scoped` exactly once outside registry locks and returns that exact handle and
    /// definition sample.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-02, PROTO-INV-07
    pub fn resolve_effective_tool(
        &self,
        scope: &Scope,
        allowlist: Option<&[String]>,
        overlay: &ToolOverlay,
        name: &str,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        if !allowlist_permits(allowlist, name) || overlay.is_hidden(name) {
            return None;
        }
        let candidate = {
            let state = self.read();
            match overlay.added_entry(name) {
                Some(entry) if !state.reservations.contains(name) => {
                    if !overlay_entry_allows(entry, allowlist, name) {
                        return None;
                    }
                    Arc::clone(&entry.tool)
                }
                _ => {
                    let registered = state.tools.get(name)?;
                    if registered.visibility != ToolVisibility::Visible {
                        return None;
                    }
                    Arc::clone(&registered.tool)
                }
            }
        };
        let definition = candidate.definition_scoped(scope);
        let definition = valid_definition_for_name(name, definition)?;
        Some((candidate, definition))
    }

    /// Effective ascending-sorted scoped definitions using the same override, hide, allowlist,
    /// and single-sample validation rules as [`ToolRegistry::resolve_effective_tool`].
    ///
    /// Base visible tools and explicit `overlay.add` entries combine; hidden names, reserved
    /// shadow attempts, invalid or name-mismatched definitions, and names outside the allowlist
    /// are excluded. Each candidate samples `definition_scoped` once outside registry locks.
    ///
    /// Spec: PROTO-API-04, PROTO-INV-02, PROTO-INV-07
    pub fn definitions_effective_scoped(
        &self,
        scope: &Scope,
        allowlist: Option<&[String]>,
        overlay: &ToolOverlay,
    ) -> Vec<ToolDefinition> {
        let candidates: BTreeMap<String, Arc<dyn Tool>> = {
            let state = self.read();
            let mut candidates = BTreeMap::new();
            for (name, registered) in &state.tools {
                if registered.visibility != ToolVisibility::Visible
                    || !allowlist_permits(allowlist, name)
                    || overlay.is_hidden(name)
                {
                    continue;
                }
                candidates.insert(name.clone(), Arc::clone(&registered.tool));
            }
            for (name, entry) in overlay.added() {
                if state.reservations.contains(name)
                    || !allowlist_permits(allowlist, name)
                    || !overlay_entry_allows(entry, allowlist, name)
                {
                    continue;
                }
                candidates.insert(name.to_string(), Arc::clone(&entry.tool));
            }
            candidates
        };
        candidates
            .into_iter()
            .filter_map(|(name, tool)| {
                let definition = current_valid_scoped_definition(&name, tool.as_ref(), scope)?;
                Some(provider_definition(definition, tool.requires_description()))
            })
            .collect()
    }
}

fn allowlist_permits(allowlist: Option<&[String]>, name: &str) -> bool {
    match allowlist {
        Some(allowed) => allowed.iter().any(|entry| entry == name),
        None => true,
    }
}

fn overlay_entry_allows(
    entry: &ToolOverlayEntry,
    allowlist: Option<&[String]>,
    name: &str,
) -> bool {
    match entry.allowlist_mode {
        OverlayAllowlistMode::RequireAllowlist => allowlist_permits(allowlist, name),
    }
}

fn provider_definition(
    definition: ToolDefinition,
    requires_description: bool,
) -> ToolDefinition {
    if !requires_description {
        return definition;
    }
    let schema = match &definition.raw_json_schema {
        Some(raw) => raw.clone(),
        None => generated_tool_schema(&definition),
    };
    ToolDefinition {
        raw_json_schema: Some(project_tool_schema(&schema, true)),
        ..definition
    }
}

/// Executes tool batches directly under the caller's `&Scope`, preserving narrowed
/// `WorkspacePolicy`, `AgentContextState`, turn `CancellationToken`, and subagent ancestry while
/// `tool.batch.*` remain observational events.
///
/// The executor captures the live narrowed policy from `scope` and passes it explicitly to
/// [`Tool::execute`] as the per-call snapshot; the snapshot is not carried across the call
/// boundary by the `Scope` itself.
///
/// Spec: PROTO-API-04, PROTO-DEC-05
#[async_trait::async_trait]
pub trait ToolExecutor: Send + Sync {
    async fn execute_batch(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>>;
    /// Presentation-aware batch dispatch with input-aligned invocation handles.
    ///
    /// The default delegates unchanged to [`ToolExecutor::execute_batch`] and ignores the
    /// handles.
    ///
    /// Spec: PROTO-API-13
    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
        _presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        self.execute_batch(scope, batch_id, calls).await
    }
}

/// Invocation-local public channel for built-in and extension tools to attach normalized
/// image attachments to their [`ToolCallResult`] (`PROTO-API-04`).
///
/// The executor installs a fresh unsealed handle at [`crate::keys::TOOL_IMAGE_OUTPUT`] on each
/// tool invocation scope after `TOOL_BEFORE_EXECUTE`, and calls [`ToolImageOutput::seal_and_take`]
/// immediately after execution before `TOOL_AFTER_EXECUTE` runs so hooks cannot forge attachments.
///
/// Spec: PROTO-API-04
#[derive(Clone, Default)]
pub struct ToolImageOutput {
    inner: Arc<std::sync::Mutex<ToolImageOutputInner>>,
}

#[derive(Default)]
struct ToolImageOutputInner {
    images: Vec<crate::ImageAttachment>,
    sealed: bool,
}

impl std::fmt::Debug for ToolImageOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f.debug_struct("ToolImageOutput")
            .field("count", &guard.images.len())
            .field("sealed", &guard.sealed)
            .finish()
    }
}

impl ToolImageOutput {
    /// Creates one open, empty invocation collector.
    ///
    /// Spec: PROTO-API-04
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces the stored normalized images while the handle is still open.
    ///
    /// Fails with [`CoreError::Config`] once [`Self::seal_and_take`] has sealed the handle.
    ///
    /// Spec: PROTO-API-04
    pub fn set_images(&self, images: Vec<crate::ImageAttachment>) -> CoreResult<()> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.sealed {
            return Err(CoreError::Config("tool image output is sealed".into()));
        }
        guard.images = images;
        Ok(())
    }

    /// Seals the handle and drains all stored images once.
    ///
    /// Subsequent calls to [`Self::set_images`] fail and subsequent [`Self::seal_and_take`] calls
    /// return an empty vector.
    ///
    /// Spec: PROTO-API-04
    pub fn seal_and_take(&self) -> Vec<crate::ImageAttachment> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.sealed = true;
        std::mem::take(&mut guard.images)
    }

    /// Returns whether the handle has been sealed.
    ///
    /// Spec: PROTO-API-04
    pub fn is_sealed(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sealed
    }
}

/// Normalizes `inputs` once through the scoped [`crate::ContextManager`] and stores them into the
/// current tool invocation's public [`ToolImageOutput`] channel (`PROTO-API-04`).
///
/// Requires an open [`crate::keys::TOOL_IMAGE_OUTPUT`] handle on `scope`. Empty `inputs` clears
/// any previously staged images without requiring `ContextManager`; nonempty `inputs` fails with
/// `CoreError::ServiceMissing("ContextManager")` if the service is absent.
///
/// Spec: PROTO-API-04
pub fn attach_tool_images(
    scope: &Scope,
    inputs: &[crate::ImageInput],
) -> CoreResult<Vec<crate::ImageAttachment>> {
    let channel = scope
        .get_inherited::<ToolImageOutput>(&crate::keys::TOOL_IMAGE_OUTPUT)?
        .ok_or_else(|| CoreError::Config("tool image output requires a tool executor".into()))?;
    if channel.is_sealed() {
        return Err(CoreError::Config("tool image output is sealed".into()));
    }
    if inputs.is_empty() {
        channel.set_images(Vec::new())?;
        return Ok(Vec::new());
    }
    let manager = scope
        .service::<dyn crate::ContextManager>()
        .ok_or(CoreError::ServiceMissing("ContextManager"))?;
    let normalized = manager.normalize_images(inputs)?;
    channel.set_images(normalized.clone())?;
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct StubImageManager;

    #[async_trait::async_trait]
    impl crate::ContextManager for StubImageManager {
        fn normalize_images(
            &self,
            images: &[crate::ImageInput],
        ) -> CoreResult<Vec<crate::ImageAttachment>> {
            Ok(images
                .iter()
                .map(|_| crate::ImageAttachment {
                    mime_type: "image/png".to_string(),
                    data_base64: "YWJj".to_string(),
                })
                .collect())
        }

        async fn status(
            &self,
            _execution: &dyn crate::ContextExecution,
        ) -> CoreResult<crate::ContextStatus> {
            unreachable!()
        }

        async fn before_dispatch(
            &self,
            _execution: &dyn crate::ContextExecution,
            _request: &crate::LlmRequest,
            _target: &crate::ModelSpec,
            _effective_window: Option<u64>,
        ) -> CoreResult<crate::ContextProjection> {
            unreachable!()
        }

        async fn after_response(
            &self,
            _execution: &dyn crate::ContextExecution,
            _target: &crate::ModelSpec,
            _effective_window: Option<u64>,
            _response: &crate::LlmResponse,
        ) -> CoreResult<()> {
            unreachable!()
        }

        async fn on_overflow(
            &self,
            _execution: &dyn crate::ContextExecution,
            _request: &crate::LlmRequest,
            _target: &crate::ModelSpec,
            _effective_window: Option<u64>,
        ) -> CoreResult<Option<crate::ContextProjection>> {
            unreachable!()
        }
    }

    #[test]
    fn tool_image_output_normalizes_attaches_and_seals() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let input = crate::ImageInput::Bytes {
            mime_type: Some("image/png".into()),
            bytes: vec![1, 2, 3].into(),
        };
        assert!(attach_tool_images(&root, std::slice::from_ref(&input)).is_err());

        let invocation = root.fork();
        let output = ToolImageOutput::new();
        invocation.set_local(&crate::keys::TOOL_IMAGE_OUTPUT, output.clone());
        assert!(matches!(
            attach_tool_images(&invocation, std::slice::from_ref(&input)),
            Err(CoreError::ServiceMissing("ContextManager"))
        ));
        assert!(attach_tool_images(&invocation, &[]).unwrap().is_empty());

        root.register_service::<dyn crate::ContextManager>(Arc::new(StubImageManager))
            .unwrap();
        let child = invocation.fork();
        let attached = attach_tool_images(&child, std::slice::from_ref(&input)).unwrap();
        assert_eq!(attached.len(), 1);
        assert_eq!(attached[0].mime_type, "image/png");
        assert!(!output.is_sealed());
        assert!(!format!("{output:?}").contains("YWJj"));

        let drained = output.seal_and_take();
        assert_eq!(drained, attached);
        assert!(output.is_sealed());
        assert!(output.seal_and_take().is_empty());
        assert!(output.set_images(Vec::new()).is_err());
        assert!(attach_tool_images(&child, std::slice::from_ref(&input)).is_err());
    }

    struct CountingTool {
        name: &'static str,
        definitions: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Tool for CountingTool {
        fn definition(&self) -> ToolDefinition {
            self.definitions.fetch_add(1, Ordering::SeqCst);
            ToolDefinition {
                name: self.name.to_string(),
                description: "counting tool".to_string(),
                parameters: vec![ParameterSpec {
                    name: "input".to_string(),
                    description: "stub payload".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                }],
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, Value>,
        ) -> CoreResult<String> {
            Ok(String::new())
        }
    }

    #[test]
    fn public_names_lists_only_visible_registered_names_without_callbacks() {
        let registry = ToolRegistry::new();
        let zeta_definitions = Arc::new(AtomicUsize::new(0));
        let alpha_definitions = Arc::new(AtomicUsize::new(0));
        let hidden_definitions = Arc::new(AtomicUsize::new(0));
        registry
            .register(Arc::new(CountingTool {
                name: "zeta",
                definitions: Arc::clone(&zeta_definitions),
            }))
            .unwrap();
        registry
            .register(Arc::new(CountingTool {
                name: "alpha",
                definitions: Arc::clone(&alpha_definitions),
            }))
            .unwrap();
        let hidden = registry.reserve("hidden").unwrap();
        registry
            .register_reserved(
                &hidden,
                Arc::new(CountingTool {
                    name: "hidden",
                    definitions: Arc::clone(&hidden_definitions),
                }),
                ToolVisibility::Hidden,
            )
            .unwrap();
        registry.reserve("reserved_only").unwrap();
        assert_eq!(zeta_definitions.load(Ordering::SeqCst), 1);
        assert_eq!(alpha_definitions.load(Ordering::SeqCst), 1);
        assert_eq!(hidden_definitions.load(Ordering::SeqCst), 1);

        assert_eq!(
            registry.public_names(),
            vec!["alpha".to_string(), "zeta".to_string()]
        );
        assert_eq!(zeta_definitions.load(Ordering::SeqCst), 1);
        assert_eq!(alpha_definitions.load(Ordering::SeqCst), 1);
        assert_eq!(hidden_definitions.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn bg_wait_tool_auto_during_approval_defaults_true() {
        let tool = CountingTool {
            name: "policy",
            definitions: Arc::new(AtomicUsize::new(0)),
        };
        assert!(tool.auto_during_approval());
    }
}
