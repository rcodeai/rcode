//! Structured JSON tool contract, thread-safe tool registry, and `ToolExecutor` service trait.
//!
//! Spec: PROTO-API-04, PROTO-INV-03, PROTO-DEC-01, PROTO-DEC-03

mod validation;
pub use validation::{validate_tool_description, ToolDefinitionError};

use crate::ToolCallRequest;
use crate::ToolCallResult;
use crate::ToolPresentationHandle;
use crate::ToolPresentationHints;
use crate::ToolResultDisplay;
use crate::WorkspacePolicy;
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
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

fn validate_executable_definition(
    definition: &ToolDefinition,
) -> Result<(), ExecutableDefinitionError> {
    if definition.validate().is_err() || declares_reserved_argument(definition) {
        return Err(ExecutableDefinitionError::Invalid);
    }
    validation::validate_framework_projection(definition)
        .map_err(ExecutableDefinitionError::UnsafeProjection)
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
}

struct RegisteredTool {
    tool: Arc<dyn Tool>,
    visibility: ToolVisibility,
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
            validate_executable_definition(&definition)
                .map_err(ExecutableDefinitionError::into_core_error)?;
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
            },
        );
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
            validate_executable_definition(&definition)
                .map_err(ExecutableDefinitionError::into_core_error)?;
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
            RegisteredTool { tool, visibility },
        );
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
        Ok(())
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
