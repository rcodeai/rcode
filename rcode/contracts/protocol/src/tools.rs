//! Structured JSON tool contract, thread-safe tool registry, and `ToolExecutor` service trait.
//!
//! Spec: PROTO-API-04, PROTO-INV-03, PROTO-DEC-01, PROTO-DEC-03

mod validation;
pub use validation::ToolDefinitionError;

use crate::ToolCallRequest;
use crate::ToolCallResult;
use crate::ToolPresentationHandle;
use crate::ToolPresentationHints;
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

/// Executable tool implementation registered by official or user extensions.
///
/// Spec: PROTO-API-04
#[async_trait::async_trait]
pub trait Tool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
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
    /// Renders deterministic display-only Markdown from the original assistant call, the
    /// validated canonical tool result after hooks and output limits, and the optional accepted
    /// provider display object.
    ///
    /// The default returns `None`, meaning no result frame is rendered. Implementations must be
    /// pure display projection: never re-execute the tool, never mutate execution state, and
    /// never read bridge output as Markdown. Empty returns produce no frame.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&serde_json::Map<String, serde_json::Value>>,
    ) -> Option<String> {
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

fn current_valid_definition(name: &str, tool: &dyn Tool) -> Option<ToolDefinition> {
    let definition = tool.definition();
    if definition.name != name || definition.validate().is_err() {
        return None;
    }
    Some(definition)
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
            definition
                .validate()
                .map_err(|_| invalid_tool_definition_error())?;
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
            definition
                .validate()
                .map_err(|_| invalid_tool_definition_error())?;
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
        let mut tools: Vec<(String, Arc<dyn Tool>)> = {
            let state = self.read();
            state
                .tools
                .iter()
                .filter(|(_, registered)| registered.visibility == ToolVisibility::Visible)
                .map(|(name, registered)| (name.clone(), Arc::clone(&registered.tool)))
                .collect()
        };
        tools.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        tools
            .into_iter()
            .filter_map(|(name, tool)| {
                current_valid_definition(&name, tool.as_ref()).map(|_| name)
            })
            .collect()
    }

    /// Returns exact current valid definitions for visible registrations, filtered by an
    /// optional allowlist (used for narrowed subagent scopes) and ordered by tool name.
    pub fn definitions(&self, allowlist: Option<&[String]>) -> Vec<ToolDefinition> {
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
            .into_iter()
            .filter_map(|(name, tool)| current_valid_definition(&name, tool.as_ref()))
            .collect()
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
