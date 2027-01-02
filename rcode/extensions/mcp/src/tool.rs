//! `McpTool` route-bound invocation, CallGuard, approval grants and `MCP-ERR-01` (`MCP-API-05`).

use crate::config::ToolPolicy;
use crate::discovery::{canonical_map_digest, lock_sync, Discovery};
use crate::error::{
    fixed_error, INPUT_REQUIRED_MESSAGE, OUTCOME_UNKNOWN_MESSAGE,
};
use crate::state::WorkspaceToolPin;
use crate::transport::{CallPhase, McpConnection};
use rcode_config_contract::ConfigSourceLayer;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, AgentContextState, AgentId, ApprovalBroker, ApprovalDecision, ApprovalOperation,
    ApprovalUnavailable, DeferredToolMode, DeferredToolSet, ImageAttachment, ImageInput,
    McpInvocationBinding, McpInvocationRoute, NativeToolSelections, ProjectedNativeToolSet,
    SessionId, Tool, ToolCacheEpoch, ToolCallResult, ToolDefinition, ToolHandoffReceipt,
    ToolImageOutput, ToolOverlay, ToolPresentationHandle, ToolRegistry, TurnId, TurnState,
    WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME,
};
use rcode_vault_contract::VaultKey;
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_SHARED_MCP,
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use uuid::Uuid;
use zeroize::Zeroizing;

const APPROVAL_DESCRIPTION: &str = "Approve MCP tool call";
const REAUTH_REQUIRED_MESSAGE: &str =
    "MCP tool authorization changed or was revoked; re-authorization is required before retrying.";
const REMOTE_FAILURE_MESSAGE: &str = "MCP tool call failed without a valid tool result.";
const DENIED_PREFIX: &str = "Denied. ";

/// Pinned publication binding for one `McpTool` admission (`MCP-API-05`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationStamp {
    pub config_generation: u64,
    pub attempt_id: u64,
    pub version: u64,
}

/// RAII settlement guard: if the invocation future is dropped after handoff was committed to
/// transport, settle `outcome-unknown` into the lease-owned `ToolHandoffReceipt` so settlement is
/// independent of the `McpTool`/batch future lifetime (`MCP-API-05`, `MCP-INV-06`).
struct HandoffSettlementGuard {
    receipt: Option<ToolHandoffReceipt>,
    call_id: String,
    call_name: String,
    handoff: Arc<AtomicBool>,
    max_output_chars: usize,
    disarmed: bool,
}

impl HandoffSettlementGuard {
    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for HandoffSettlementGuard {
    fn drop(&mut self) {
        if self.disarmed || !self.handoff.load(Ordering::Acquire) {
            return;
        }
        let Some(receipt) = self.receipt.take() else {
            return;
        };
        let candidate = bounded_mcp_candidate(
            &self.call_id,
            &self.call_name,
            &mcp_result_json(true, OUTCOME_UNKNOWN_MESSAGE, None),
            true,
            self.max_output_chars,
            Vec::new(),
        );
        let _ = receipt.try_settle(candidate);
    }
}

#[derive(Clone)]
struct CallerIdentity {
    agent: AgentContextState,
    turn: TurnState,
}

struct CallGrant {
    caller_session: SessionId,
    caller_agent: AgentId,
    caller_turn: TurnId,
    server_id: String,
    tool_name: String,
    reference: String,
    binding_version: u64,
    publication: PublicationStamp,
    binding_stamp: u64,
    route: McpInvocationRoute,
    call_id: String,
    args_digest: [u8; 32],
}

impl CallGrant {
    #[allow(clippy::too_many_arguments)]
    fn matches_binding(
        &self,
        binding: &McpInvocationBinding,
        args_digest: &[u8; 32],
        stamp: PublicationStamp,
        caller: &CallerIdentity,
        server_id: &str,
        tool_name: &str,
        reference: &str,
        binding_version: u64,
    ) -> bool {
        self.caller_session == caller.agent.session_id
            && self.caller_agent == caller.agent.agent_id
            && self.caller_turn == caller.turn.turn_id
            && self.server_id == server_id
            && self.tool_name == tool_name
            && self.reference == reference
            && self.binding_version == binding_version
            && self.publication == stamp
            && self.binding_stamp == binding.stamp()
            && self.route == binding.route()
            && self.call_id == binding.call_id()
            && &self.args_digest == args_digest
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PreFailure {
    Reauthorize,
    Guard,
}

/// MCP deferred tool pinned to one declaration version (`MCP-API-03`, `MCP-API-05`).
pub struct McpTool {
    shared: Arc<crate::state::McpShared>,
    discovery: Weak<Discovery>,
    deferred: DeferredToolSet,
    tool_registry: Arc<ToolRegistry>,
    server_id: String,
    tool_name: String,
    raw_tool_name: String,
    workspace: Option<WorkspaceToolPin>,
    pinned_definition: ToolDefinition,
    bound_version: AtomicU64,
}

impl McpTool {
    pub(crate) fn new(
        shared: Arc<crate::state::McpShared>,
        discovery: Weak<Discovery>,
        deferred: DeferredToolSet,
        tool_registry: Arc<ToolRegistry>,
        server_id: String,
        tool_name: String,
        definition: ToolDefinition,
        raw_tool_name: String,
        workspace: Option<WorkspaceToolPin>,
    ) -> Self {
        Self {
            shared,
            discovery,
            deferred,
            tool_registry,
            server_id,
            tool_name,
            raw_tool_name,
            workspace,
            pinned_definition: definition,
            bound_version: AtomicU64::new(0),
        }
    }

    pub(crate) fn set_bound_version(&self, version: u64) {
        self.bound_version.store(version, Ordering::Release);
    }

    pub fn bound_version(&self) -> u64 {
        self.bound_version.load(Ordering::Acquire)
    }

    fn workspace_cwd(&self) -> Option<&Path> {
        self.workspace
            .as_ref()
            .map(|pin| pin.canonical_cwd.as_path())
    }

    /// Project-only workspace pin/grant recheck at every CallGuard stage (`MCP-API-05`).
    fn workspace_guard(&self, scope: &Scope) -> bool {
        let Some(pin) = &self.workspace else {
            return true;
        };
        if !self
            .shared
            .workspace_projection_live(&pin.canonical_cwd, pin.layer, pin)
        {
            return false;
        }
        let Some(meta) = scope
            .get_inherited(&keys::SESSION_META)
            .ok()
            .flatten()
        else {
            return false;
        };
        if meta.directory.as_deref() != Some(pin.canonical_cwd.as_path()) {
            return false;
        }
        let gate = self
            .shared
            .trust_gate()
            .or_else(|| scope.service::<dyn WorkspaceTrustGate>());
        let Some(gate) = gate else {
            return false;
        };
        let trust = gate.snapshot(&pin.canonical_cwd);
        let permission = match pin.layer {
            ConfigSourceLayer::ProjectShared => PERMISSION_CONFIG_SHARED_MCP,
            ConfigSourceLayer::ProjectLocal => PERMISSION_CONFIG_LOCAL_MCP,
            ConfigSourceLayer::Global => return false,
        };
        trust.generation == pin.pinned_trust_generation && trust.is_granted(permission)
    }

    fn bound_connection(&self, stamp: PublicationStamp) -> Option<Arc<McpConnection>> {
        self.shared.live_connection_for(
            self.workspace_cwd(),
            &self.server_id,
            stamp.config_generation,
            stamp.attempt_id,
        )
    }

    fn call_guard(
        &self,
        scope: &Scope,
        stamp: PublicationStamp,
        route: McpInvocationRoute,
        caller: &CallerIdentity,
    ) -> bool {
        self.call_guard_inner(scope, stamp, route, caller).is_some()
    }

    fn call_guard_inner(
        &self,
        scope: &Scope,
        stamp: PublicationStamp,
        route: McpInvocationRoute,
        caller: &CallerIdentity,
    ) -> Option<()> {
        let bound_version = self.bound_version();
        if bound_version == 0
            || stamp.version != bound_version
            || scope.cancellation().is_cancelled()
            || self.shared.is_stop_ingress()
        {
            return None;
        }

        // Caller identity (session/agent/turn IDs) must match call-start trusted scope values.
        let scope_agent: AgentContextState = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten()?;
        let scope_turn: TurnState = scope.get_inherited(&keys::TURN_STATE).ok().flatten()?;
        if scope_agent.session_id != caller.agent.session_id
            || scope_agent.agent_id != caller.agent.agent_id
            || scope_turn.session_id != caller.turn.session_id
            || scope_turn.agent_id != caller.turn.agent_id
            || scope_turn.turn_id != caller.turn.turn_id
        {
            return None;
        }

        let selections: NativeToolSelections =
            scope.get_inherited(&keys::NATIVE_TOOL_SELECTIONS).ok().flatten()?;
        if selections.session_id() != &caller.agent.session_id {
            return None;
        }

        if !self.workspace_guard(scope) {
            return None;
        }

        // Live(name) + exact PublicationStamp on map, live config and live connection.
        let discovery = self.discovery.upgrade()?;
        let (context, entry) =
            discovery.find_server_tool_for_scope(scope, &self.server_id, &self.tool_name)?;
        if !discovery.live_context_valid_for_scope(scope, &context)
            || context.config_generation != stamp.config_generation
            || context.attempt_id != stamp.attempt_id
            || entry.declaration.version() != bound_version
            || entry.tool_name != self.tool_name
            || entry.raw_tool_name != self.raw_tool_name
            || context.workspace.is_some() != self.workspace.is_some()
            || entry.workspace.as_ref().map(|pin| pin.canonical_cwd.as_path())
                != self.workspace_cwd()
            || !same_tool_handle(entry.declaration.tool(), self)
        {
            return None;
        }
        let scoped_decl = self.deferred.get_for_scope(scope, &self.tool_name)?;
        if scoped_decl.version() != stamp.version
            || entry.declaration.version() != scoped_decl.version()
            || !same_tool_handle(scoped_decl.tool(), self)
        {
            return None;
        }

        let live_conn = self.bound_connection(stamp)?;
        if live_conn.attempt_id() != stamp.attempt_id {
            return None;
        }

        // Live allowlist and merged ToolOverlay must pass.
        if let Some(allowlist) = &scope_agent.allowed_tools {
            if !allowlist.iter().any(|name| name == &self.tool_name) {
                return None;
            }
        }
        let overlay = ToolOverlay::merge_inherited(scope).ok()?;
        if overlay.is_hidden(&self.tool_name) {
            return None;
        }

        let cwd = self.workspace_cwd();
        let def_snap = self.deferred.snapshot_for_scope(scope);
        let sel_snap = selections.snapshot();
        let allowlist = scope_agent.allowed_tools.as_deref();

        match route {
            McpInvocationRoute::Native => {
                let mode = self
                    .shared
                    .server_effective_tool_mode_for(cwd, &self.server_id)?;
                if !matches!(mode, DeferredToolMode::Auto | DeferredToolMode::Native) {
                    return None;
                }
                let projected: ProjectedNativeToolSet =
                    scope.get_inherited(&keys::TOOL_PROJECTED_NATIVE).ok().flatten()?;
                let (projected_tool, projected_def) = projected.resolve_projected_tool(
                    &self.tool_registry,
                    &def_snap,
                    &sel_snap,
                    &self.tool_name,
                    &overlay,
                    allowlist,
                )?;
                if !same_tool_handle(&projected_tool, self)
                    || projected_def != self.pinned_definition
                    || sel_snap.get(&self.tool_name)?.version() != stamp.version
                {
                    return None;
                }
                let epoch: ToolCacheEpoch = scope.get_inherited(&keys::TOOL_CACHE_EPOCH).ok().flatten()?;
                let epoch_ok = if epoch.contains_name(&self.tool_name) {
                    epoch
                        .definitions()
                        .iter()
                        .find(|definition| definition.name.as_str() == self.tool_name.as_str())
                        .is_some_and(|definition| definition == &self.pinned_definition)
                } else {
                    projected.get(&self.tool_name).is_some()
                };
                if !epoch_ok {
                    return None;
                }
            }
            McpInvocationRoute::Bridge => {
                let mode = self
                    .shared
                    .server_effective_tool_mode_for(cwd, &self.server_id)?;
                if !matches!(mode, DeferredToolMode::Auto | DeferredToolMode::Dynamic) {
                    return None;
                }
                let disable_when_native = scope
                    .config()
                    .raw_section("tool_runtime")
                    .and_then(|section| section.get("disable_dynamic_tool_when_native_available"))
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let epoch: Option<ToolCacheEpoch> =
                    scope.get_inherited(&keys::TOOL_CACHE_EPOCH).ok().flatten();
                if let Some(epoch) = &epoch {
                    if !epoch.contains_name(DYNAMIC_TOOL_BRIDGE_NAME)
                        || (disable_when_native && epoch.contains_name(&self.tool_name))
                    {
                        return None;
                    }
                }
                if disable_when_native {
                    let projected: Option<ProjectedNativeToolSet> =
                        scope.get_inherited(&keys::TOOL_PROJECTED_NATIVE).ok().flatten();
                    if let Some(projected) = &projected {
                        if projected.get(&self.tool_name).is_some() {
                            return None;
                        }
                    }
                }
                // Class-B bridge availability: canonical registered `dynamic_tool` handle,
                // live registry visibility, allowlist/overlay, and target ceilings.
                if self.tool_name == DYNAMIC_TOOL_BRIDGE_NAME
                    || !self
                        .tool_registry
                        .public_names()
                        .iter()
                        .any(|name| name == DYNAMIC_TOOL_BRIDGE_NAME)
                    || overlay.is_hidden(DYNAMIC_TOOL_BRIDGE_NAME)
                    || self.tool_registry.is_reserved(&self.tool_name)
                    || self.tool_registry.is_registered(&self.tool_name)
                {
                    return None;
                }
                let canonical_bridge = self.tool_registry.get(DYNAMIC_TOOL_BRIDGE_NAME)?;
                let (resolved_bridge, _) = self.tool_registry.resolve_effective_tool(
                    scope,
                    allowlist,
                    &overlay,
                    DYNAMIC_TOOL_BRIDGE_NAME,
                )?;
                if !Arc::ptr_eq(&resolved_bridge, &canonical_bridge)
                    || !self.tool_registry.is_reserved(DYNAMIC_TOOL_BRIDGE_NAME)
                {
                    return None;
                }
                let (resolved_tool, resolved_def) = sel_snap.resolve_selected_tool(
                    &self.tool_registry,
                    &def_snap,
                    &self.tool_name,
                    &overlay,
                    allowlist,
                )?;
                if !same_tool_handle(&resolved_tool, self)
                    || resolved_def != self.pinned_definition
                    || sel_snap.get(&self.tool_name)?.version() != stamp.version
                    || def_snap.get(&self.tool_name)?.version() != stamp.version
                {
                    return None;
                }
            }
        }
        Some(())
    }

    async fn run_invocation(
        &self,
        scope: &Scope,
        args: Map<String, Value>,
        route_binding: Option<McpInvocationBinding>,
        receipt_name: &str,
        max_output_chars: usize,
    ) -> CoreResult<String> {
        // 1. Executor binding verification pre-broker/pre-network (never minted by McpTool).
        let binding = route_binding.ok_or_else(fixed_error)?;
        let args_digest = canonical_map_digest(&args);
        if binding.arguments_digest() != &args_digest || binding.call_id().is_empty() {
            return Err(fixed_error());
        }
        let route = binding.route();

        let caller_agent: AgentContextState = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(fixed_error)?;
        let caller_turn: TurnState = scope
            .get_inherited(&keys::TURN_STATE)?
            .ok_or_else(fixed_error)?;
        if caller_agent.session_id != caller_turn.session_id || caller_agent.agent_id != caller_turn.agent_id {
            return Err(fixed_error());
        }
        let caller = CallerIdentity {
            agent: caller_agent,
            turn: caller_turn,
        };

        let discovery = self.discovery.upgrade().ok_or_else(fixed_error)?;
        let (map_context, entry) = discovery
            .find_server_tool_for_scope(scope, &self.server_id, &self.tool_name)
            .ok_or_else(fixed_error)?;
        let stamp = PublicationStamp {
            config_generation: map_context.config_generation,
            attempt_id: map_context.attempt_id,
            version: entry.declaration.version(),
        };
        if stamp.version != self.bound_version() {
            return Err(fixed_error());
        }

        // Admission CallGuard.
        if !self.call_guard(scope, stamp, route, &caller) {
            return Err(fixed_error());
        }
        let conn = self.bound_connection(stamp).ok_or_else(fixed_error)?;

        let policy = self
            .shared
            .server_tool_policy_for(self.workspace_cwd(), &self.server_id)
            .ok_or_else(fixed_error)?;
        let grant: Option<CallGrant> = match policy {
            ToolPolicy::Allow => None,
            ToolPolicy::Deny => return Err(fixed_error()),
            ToolPolicy::Ask => {
                let Some(broker) = scope.service::<ApprovalBroker>() else {
                    return Ok(unavailable_approval_json(None));
                };
                let mut approval_call_id = Uuid::new_v4().to_string();
                while approval_call_id == binding.call_id() {
                    approval_call_id = Uuid::new_v4().to_string();
                }
                let operation = ApprovalOperation::McpTool {
                    server_id: self.server_id.clone(),
                    tool_name: self.tool_name.clone(),
                    reference: entry.reference.clone(),
                    binding_version: self.bound_version(),
                };
                let request_fut = broker.request_scoped(
                    scope,
                    caller.agent.session_id.clone(),
                    caller.agent.agent_id.clone(),
                    caller.turn.turn_id.clone(),
                    approval_call_id,
                    APPROVAL_DESCRIPTION,
                    operation,
                );
                tokio::pin!(request_fut);
                let decision = tokio::select! {
                    biased;
                    decision = &mut request_fut => decision,
                    _ = scope.cancellation().cancelled() => {
                        return Err(CoreError::Cancelled);
                    }
                };
                match decision {
                    ApprovalDecision::Allow => Some(CallGrant {
                        caller_session: caller.agent.session_id.clone(),
                        caller_agent: caller.agent.agent_id.clone(),
                        caller_turn: caller.turn.turn_id.clone(),
                        server_id: self.server_id.clone(),
                        tool_name: self.tool_name.clone(),
                        reference: entry.reference.clone(),
                        binding_version: self.bound_version(),
                        publication: stamp,
                        binding_stamp: binding.stamp(),
                        route,
                        call_id: binding.call_id().to_owned(),
                        args_digest,
                    }),
                    ApprovalDecision::Deny(advice) => return Ok(deny_approval_json(advice)),
                    ApprovalDecision::Unavailable(cause) => {
                        return Ok(unavailable_approval_json(Some(cause)));
                    }
                }
            }
        };

        // Second CallGuard after approval wait and before queueing at transport handoff.
        if !self.call_guard(scope, stamp, route, &caller)
            || canonical_map_digest(&args) != args_digest
            || binding.route() != route
        {
            return Err(fixed_error());
        }

        let call_cancel = crate::transport::CancellationToken::new();
        // Queue for the transport send permit BEFORE resolving Vault so a rotation during the
        // queue wait is observed by the fresh Vault read rather than an older sample.
        let permit = {
            let mut permit_fut = Box::pin(conn.acquire_send_permit(&call_cancel));
            let mut cancel_forwarded = false;
            loop {
                tokio::select! {
                    biased;
                    result = &mut permit_fut => break result,
                    _ = scope.cancellation().cancelled(), if !cancel_forwarded => {
                        cancel_forwarded = true;
                        call_cancel.cancel();
                    }
                }
            }
        };
        let permit = match permit {
            Ok(permit) => permit,
            Err(_) => return Err(fixed_error()),
        };

        // Pre-send Vault recheck for auth-configured HTTP servers under cancel and the
        // permit's absolute deadline (queue wait is never restarted).
        let recheck_secret: Option<Zeroizing<String>> = match self
            .shared
            .server_auth_for(self.workspace_cwd(), &self.server_id)
        {
            None => None,
            Some(auth) => {
                let vault = self
                    .shared
                    .vault()
                    .or_else(|| scope.service::<dyn rcode_vault_contract::Vault>())
                    .ok_or_else(fixed_error)?;
                let key = VaultKey::new("mcp", auth.vault_name()).map_err(|_| fixed_error())?;
                let get_fut = vault.get(&key);
                tokio::pin!(get_fut);
                let vault_outcome = tokio::select! {
                    biased;
                    result = tokio::time::timeout_at(permit.deadline(), &mut get_fut) => {
                        match result {
                            Ok(result) => Some(result),
                            Err(_) => None,
                        }
                    }
                    _ = scope.cancellation().cancelled() => None,
                };
                let Some(Ok(Some(value))) = vault_outcome else {
                    return Err(fixed_error());
                };
                let raw = std::str::from_utf8(value.expose()).map_err(|_| fixed_error())?;
                if raw.is_empty() || raw.chars().any(|ch| ch.is_control()) {
                    return Err(fixed_error());
                }
                let secret = Zeroizing::new(raw.to_owned());
                if !conn.credential_matches(secret.as_str()) {
                    return Err(fixed_error());
                }
                Some(secret)
            }
        };

        // Move-owned wire args fixed at call start; strip bgtask only for the wire payload.
        let mut wire_args = args.clone();
        wire_args.remove(rcode_protocol::BACKGROUND_TASK_ARGUMENT);

        let failure_slot: Arc<Mutex<Option<PreFailure>>> = Arc::new(Mutex::new(None));
        let receipt = scope
            .get_inherited::<ToolHandoffReceipt>(&keys::TOOL_HANDOFF_RECEIPT)
            .ok()
            .flatten();
        let handoff_flag = Arc::new(AtomicBool::new(false));
        let mut settlement_guard = HandoffSettlementGuard {
            receipt: receipt.clone(),
            call_id: binding.call_id().to_owned(),
            call_name: receipt_name.to_owned(),
            handoff: Arc::clone(&handoff_flag),
            max_output_chars,
            disarmed: false,
        };

        let mut grant_slot = grant;
        let call_result = {
            let failure_slot_for_closure = Arc::clone(&failure_slot);
            let recheck_for_closure: Option<Zeroizing<String>> = recheck_secret;
            let conn_for_closure = Arc::clone(&conn);
            let handoff_flag_for_closure = Arc::clone(&handoff_flag);
            let binding_ref = &binding;
            let caller_ref = &caller;
            let args_ref = &args;
            let reference_ref = &entry.reference;
            let args_digest_copy = args_digest;

            let pre_handoff = move || -> Result<(), ()> {
                let fail = |kind: PreFailure| -> Result<(), ()> {
                    *lock_sync(&failure_slot_for_closure) = Some(kind);
                    Err(())
                };

                // Short synchronous mutation fence shared with publication/revocation. Held
                // only across the rechecks and commit below, never across network I/O/await.
                let _fence = self.shared.mutation_fence();

                // Live policy revocation and ask-grant availability checked before guard consume.
                let policy_now = self
                    .shared
                    .server_tool_policy_for(self.workspace_cwd(), &self.server_id);
                if !matches!(policy_now, Some(ToolPolicy::Allow | ToolPolicy::Ask)) {
                    return fail(PreFailure::Reauthorize);
                }
                if policy_now == Some(ToolPolicy::Ask) {
                    let grant_ok = grant_slot.as_ref().is_some_and(|g| {
                        g.matches_binding(
                            binding_ref,
                            &args_digest_copy,
                            stamp,
                            caller_ref,
                            &self.server_id,
                            &self.tool_name,
                            reference_ref,
                            self.bound_version(),
                        )
                    });
                    if !grant_ok {
                        return fail(PreFailure::Reauthorize);
                    }
                }

                // Full post-Vault/post-queue CallGuard + binding digest/route + bound conn + credential.
                if !self.call_guard(scope, stamp, route, caller_ref)
                    || binding_ref.arguments_digest() != &args_digest_copy
                    || canonical_map_digest(args_ref) != args_digest_copy
                    || binding_ref.route() != route
                {
                    return fail(PreFailure::Guard);
                }
                if !self
                    .shared
                    .live_connection_for(
                        self.workspace_cwd(),
                        &self.server_id,
                        stamp.config_generation,
                        stamp.attempt_id,
                    )
                    .is_some_and(|live| Arc::ptr_eq(&live, &conn_for_closure))
                {
                    return fail(PreFailure::Guard);
                }
                if let Some(expected_secret) = recheck_for_closure.as_ref() {
                    if !conn_for_closure.credential_matches(expected_secret.as_str()) {
                        return fail(PreFailure::Guard);
                    }
                }

                // Atomically verify + single-use consume the invocation-local grant (or clear unused).
                match policy_now {
                    Some(ToolPolicy::Ask) => {
                        if grant_slot.take().is_none() {
                            return fail(PreFailure::Reauthorize);
                        }
                    }
                    _ => {
                        let _ = grant_slot.take();
                    }
                }
                // From this point transport may write the frame: a dropped future must settle
                // outcome-unknown through the RAII guard.
                handoff_flag_for_closure.store(true, Ordering::Release);
                Ok(())
            };

            let mut call_fut = Box::pin(conn.call_tool_with_permit(
                permit,
                &self.raw_tool_name,
                Value::Object(wire_args),
                call_cancel.clone(),
                pre_handoff,
            ));
            let mut cancel_forwarded = false;
            loop {
                tokio::select! {
                    biased;
                    result = &mut call_fut => break result,
                    _ = scope.cancellation().cancelled(), if !cancel_forwarded => {
                        cancel_forwarded = true;
                        call_cancel.cancel();
                    }
                }
            }
        };

        settlement_guard.disarm();

        match call_result {
            Ok(value) => {
                let (is_error, output, images) = format_remote_result_with_images(scope, &value);
                Ok(settle_and_read(
                    receipt.as_ref(),
                    &binding,
                    receipt_name,
                    output,
                    is_error,
                    max_output_chars,
                    images,
                ))
            }
            Err(err) if err.input_required => {
                let output = mcp_result_json(true, INPUT_REQUIRED_MESSAGE, None);
                Ok(settle_and_read(
                    receipt.as_ref(),
                    &binding,
                    receipt_name,
                    output,
                    true,
                    max_output_chars,
                    Vec::new(),
                ))
            }
            Err(err) => match err.phase {
                CallPhase::PreHandoff => {
                    let kind = *lock_sync(&failure_slot);
                    match kind {
                        Some(PreFailure::Reauthorize) => {
                            Ok(mcp_result_json(true, REAUTH_REQUIRED_MESSAGE, None))
                        }
                        _ => {
                            if handoff_flag.load(Ordering::Acquire) {
                                let output = mcp_result_json(true, OUTCOME_UNKNOWN_MESSAGE, None);
                                Ok(settle_and_read(
                                    receipt.as_ref(),
                                    &binding,
                                    receipt_name,
                                    output,
                                    true,
                                    max_output_chars,
                                    Vec::new(),
                                ))
                            } else {
                                Err(fixed_error())
                            }
                        }
                    }
                }
                CallPhase::Protocol => {
                    let output = mcp_result_json(true, REMOTE_FAILURE_MESSAGE, None);
                    Ok(settle_and_read(
                        receipt.as_ref(),
                        &binding,
                        receipt_name,
                        output,
                        true,
                        max_output_chars,
                        Vec::new(),
                    ))
                }
                CallPhase::PostHandoffTimeout
                | CallPhase::PostHandoffCancelled
                | CallPhase::UncertainWrite => {
                    let output = mcp_result_json(true, OUTCOME_UNKNOWN_MESSAGE, None);
                    Ok(settle_and_read(
                        receipt.as_ref(),
                        &binding,
                        receipt_name,
                        output,
                        true,
                        max_output_chars,
                        Vec::new(),
                    ))
                }
            },
        }
    }
}

fn same_tool_handle(tool: &Arc<dyn Tool>, expected: &McpTool) -> bool {
    Arc::as_ptr(tool) as *const () == expected as *const McpTool as *const ()
}

/// Builds the once-only handoff receipt candidate, classifying raw untruncated output before
/// enforcing the captured Unicode-scalar ceiling (`MCP-ERR-01`, `TOOL-API-03`).
fn bounded_mcp_candidate(
    call_id: &str,
    call_name: &str,
    output: &str,
    is_error: bool,
    max_output_chars: usize,
    images: Vec<ImageAttachment>,
) -> ToolCallResult {
    let is_error = is_error || mcp_output_is_error(output);
    let (output, truncated) = match output.char_indices().nth(max_output_chars) {
        Some((boundary, _)) => (output[..boundary].to_owned(), true),
        None => (output.to_owned(), false),
    };
    ToolCallResult {
        call_id: call_id.to_owned(),
        name: call_name.to_owned(),
        output,
        is_error,
        truncated,
        images,
    }
}

fn settle_and_read(
    receipt: Option<&ToolHandoffReceipt>,
    binding: &McpInvocationBinding,
    call_name: &str,
    output: String,
    is_error: bool,
    max_output_chars: usize,
    images: Vec<ImageAttachment>,
) -> String {
    let Some(receipt) = receipt else {
        return output;
    };
    let candidate = bounded_mcp_candidate(
        binding.call_id(),
        call_name,
        &output,
        is_error,
        max_output_chars,
        images,
    );
    if receipt.try_settle(candidate) {
        // First settlement stores the budget-bounded candidate in the shared receipt while
        // returning raw untruncated output so the executor classifies raw and caps once.
        return output;
    }
    receipt
        .outcome(binding.call_id())
        .map(|settled| settled.output)
        .unwrap_or_default()
}

#[derive(Serialize)]
struct McpResultEnvelope<'a> {
    is_error: bool,
    content: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    structured_content: Option<&'a Value>,
}

fn mcp_result_json(is_error: bool, content: &str, structured: Option<&Value>) -> String {
    serde_json::to_string(&McpResultEnvelope {
        is_error,
        content,
        structured_content: structured,
    })
    .unwrap_or_else(|_| "{\"is_error\":true,\"content\":\"MCP tool result encoding failed.\"}".to_owned())
}

struct ExtractedMcpImage {
    part_index: usize,
    input: ImageInput,
}

/// Decodes standard RFC 4648 base64 (tolerating ASCII whitespace wrapping and optional padding)
/// without introducing new dependencies into `rcode-mcp`.
fn decode_mcp_base64(raw: &str) -> Option<Vec<u8>> {
    let mut clean: Vec<u8> = Vec::with_capacity(raw.len());
    for byte in raw.bytes() {
        if !byte.is_ascii_whitespace() {
            clean.push(byte);
        }
    }
    if clean.is_empty() {
        return None;
    }
    // Strip trailing '=' padding so padded and unpadded base64 decode uniformly.
    let mut pad = 0usize;
    while clean.last() == Some(&b'=') {
        clean.pop();
        pad += 1;
        if pad > 2 {
            return None;
        }
    }
    if clean.is_empty() || clean.len() % 4 == 1 {
        return None;
    }
    let decode_digit = |b: u8| -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some(u32::from(b - b'A')),
            b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
            b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((clean.len() * 3) / 4);
    let mut chunks = clean.chunks_exact(4);
    for chunk in &mut chunks {
        let a = decode_digit(chunk[0])?;
        let b = decode_digit(chunk[1])?;
        let c = decode_digit(chunk[2])?;
        let d = decode_digit(chunk[3])?;
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
    }
    match chunks.remainder() {
        [] => {}
        [c0, c1] => {
            let a = decode_digit(*c0)?;
            let b = decode_digit(*c1)?;
            out.push((((a << 2) | (b >> 4)) & 0xff) as u8);
        }
        [c0, c1, c2] => {
            let a = decode_digit(*c0)?;
            let b = decode_digit(*c1)?;
            let c = decode_digit(*c2)?;
            let n = (a << 10) | (b << 4) | (c >> 2);
            out.push(((n >> 8) & 0xff) as u8);
            out.push((n & 0xff) as u8);
        }
        _ => return None,
    }
    (!out.is_empty()).then_some(out)
}

fn parse_mcp_image_payload(raw_data: &str, declared_mime: Option<&str>) -> Option<ImageInput> {
    let trimmed = raw_data.trim();
    let (uri_mime, payload) = if let Some(rest) = trimmed.strip_prefix("data:") {
        let (header, data) = rest.split_once(',')?;
        let mime = header
            .split(';')
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        (mime, data)
    } else {
        (None, trimmed)
    };
    let bytes = decode_mcp_base64(payload)?;
    let mime_type = declared_mime
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(uri_mime)
        .map(ToOwned::to_owned);
    Some(ImageInput::Bytes {
        mime_type,
        bytes: bytes.into(),
    })
}

fn mcp_image_omission_note(error: &CoreError) -> String {
    match error {
        CoreError::ServiceMissing(_) => {
            "[image omitted: image normalization service unavailable]".to_owned()
        }
        CoreError::LimitExceeded { resource, .. } => {
            format!("[image omitted: {resource} limit exceeded]")
        }
        _ => "[image omitted: unsupported or invalid image]".to_owned(),
    }
}

fn extract_remote_content(value: &Value) -> (bool, Vec<String>, Vec<ExtractedMcpImage>, Option<&Value>) {
    let is_error = value.get("isError").and_then(Value::as_bool).unwrap_or(false);
    let mut parts: Vec<String> = Vec::new();
    let mut images: Vec<ExtractedMcpImage> = Vec::new();
    if let Some(blocks) = value.get("content").and_then(Value::as_array) {
        for block in blocks {
            let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
            match block_type {
                "text" => {
                    if let Some(text) = block.get("text").and_then(Value::as_str) {
                        parts.push(text.to_owned());
                    } else {
                        parts.push("[text]".to_owned());
                    }
                }
                "image" => {
                    let part_index = parts.len();
                    let raw_data = block.get("data").and_then(Value::as_str);
                    let declared_mime = block.get("mimeType").and_then(Value::as_str);
                    if let Some(input) = raw_data.and_then(|d| parse_mcp_image_payload(d, declared_mime)) {
                        parts.push("[image]".to_owned());
                        images.push(ExtractedMcpImage { part_index, input });
                    } else {
                        parts.push("[image]".to_owned());
                    }
                }
                "audio" => parts.push("[audio]".to_owned()),
                "resource" => {
                    let embedded_image = block.get("resource").and_then(|res| {
                        let mime = res.get("mimeType").and_then(Value::as_str)?;
                        if !mime.trim().to_ascii_lowercase().starts_with("image/") {
                            return None;
                        }
                        let blob = res.get("blob").and_then(Value::as_str)?;
                        parse_mcp_image_payload(blob, Some(mime))
                    });
                    if let Some(input) = embedded_image {
                        let part_index = parts.len();
                        parts.push("[image]".to_owned());
                        images.push(ExtractedMcpImage { part_index, input });
                    } else {
                        parts.push("[resource]".to_owned());
                    }
                }
                "resource_link" => parts.push("[resource]".to_owned()),
                _ => parts.push("[non-text]".to_owned()),
            }
        }
    }
    let structured = value.get("structuredContent").filter(|item| !item.is_null());
    (is_error, parts, images, structured)
}

#[cfg(test)]
fn format_remote_result(value: &Value) -> (bool, String) {
    if value.get("resultType").and_then(Value::as_str) == Some("input_required") {
        return (true, mcp_result_json(true, INPUT_REQUIRED_MESSAGE, None));
    }
    let (is_error, parts, _images, structured) = extract_remote_content(value);
    let content = parts.join("\n");
    (is_error, mcp_result_json(is_error, &content, structured))
}

/// Formats an MCP `tools/call` result and attaches any valid image blocks through the public
/// `PROTO-API-04` `ToolImageOutput` channel without placing raw base64 in text (`MCP-ERR-01`).
fn format_remote_result_with_images(
    scope: &Scope,
    value: &Value,
) -> (bool, String, Vec<ImageAttachment>) {
    if value.get("resultType").and_then(Value::as_str) == Some("input_required") {
        return (
            true,
            mcp_result_json(true, INPUT_REQUIRED_MESSAGE, None),
            Vec::new(),
        );
    }
    let (is_error, mut parts, extracted, structured) = extract_remote_content(value);
    let mut attached = Vec::new();
    let has_channel = matches!(
        scope.get_inherited::<ToolImageOutput>(&keys::TOOL_IMAGE_OUTPUT),
        Ok(Some(_))
    );
    if !extracted.is_empty() && has_channel {
        let all_inputs: Vec<ImageInput> = extracted.iter().map(|item| item.input.clone()).collect();
        match rcode_protocol::attach_tool_images(scope, &all_inputs) {
            Ok(normalized) => {
                attached = normalized;
            }
            Err(CoreError::ServiceMissing(name)) => {
                let note = mcp_image_omission_note(&CoreError::ServiceMissing(name));
                for item in &extracted {
                    parts[item.part_index] = note.clone();
                }
            }
            Err(_) => {
                // Fall back per-block so one invalid/unsupported image never discards valid sibling
                // images or the textual MCP tool result.
                let mut accepted_inputs: Vec<ImageInput> = Vec::new();
                for item in &extracted {
                    let mut trial = accepted_inputs.clone();
                    trial.push(item.input.clone());
                    match rcode_protocol::attach_tool_images(scope, &trial) {
                        Ok(normalized) => {
                            accepted_inputs = trial;
                            attached = normalized;
                        }
                        Err(item_err) => {
                            parts[item.part_index] = mcp_image_omission_note(&item_err);
                        }
                    }
                }
                if accepted_inputs.is_empty() {
                    let _ = rcode_protocol::attach_tool_images(scope, &[]);
                }
            }
        }
    }
    let content = parts.join("\n");
    (is_error, mcp_result_json(is_error, &content, structured), attached)
}

fn mcp_output_is_error(output: &str) -> bool {
    match serde_json::from_str::<Value>(output) {
        Ok(Value::Object(map)) => {
            map.get("is_error") == Some(&Value::Bool(true))
                && map.get("content").is_some_and(Value::is_string)
        }
        _ => false,
    }
}

fn deny_approval_json(advice: Option<String>) -> String {
    match advice {
        Some(text) => {
            let budget = 2000usize.saturating_sub(DENIED_PREFIX.chars().count());
            let cleaned: String = text
                .chars()
                .filter(|ch| !ch.is_control() && *ch != '\u{2028}' && *ch != '\u{2029}')
                .take(budget)
                .collect();
            let combined = if cleaned.is_empty() {
                "Denied by approval responder.".to_owned()
            } else {
                format!("{DENIED_PREFIX}{cleaned}")
            };
            mcp_result_json(true, &combined, None)
        }
        None => mcp_result_json(true, "Denied by approval responder.", None),
    }
}

fn unavailable_approval_json(cause: Option<ApprovalUnavailable>) -> String {
    let message = match cause {
        None | Some(ApprovalUnavailable::NoResponder) => {
            "MCP tool approval unavailable: no live approval responder (not a user denial)."
        }
        Some(ApprovalUnavailable::Disconnected) => {
            "MCP tool approval unavailable: approval responder disconnected (not a user denial)."
        }
        Some(ApprovalUnavailable::Unsubscribed) => {
            "MCP tool approval unavailable: approval responder unsubscribed (not a user denial)."
        }
        Some(ApprovalUnavailable::SessionClosed) => {
            "MCP tool approval unavailable: session closed (not a user denial)."
        }
        Some(ApprovalUnavailable::Shutdown) => {
            "MCP tool approval unavailable: approval broker shut down (not a user denial)."
        }
        Some(ApprovalUnavailable::DeliveryFailed) => {
            "MCP tool approval unavailable: approval delivery failed (not a user denial)."
        }
    };
    mcp_result_json(true, message, None)
}

#[async_trait::async_trait]
impl Tool for McpTool {
    fn definition(&self) -> ToolDefinition {
        self.pinned_definition.clone()
    }

    fn requires_description(&self) -> bool {
        false
    }

    fn preserve_output(&self, _output: &str) -> bool {
        false
    }

    fn output_is_error(&self, output: &str) -> bool {
        mcp_output_is_error(output)
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> CoreResult<String> {
        // Gated MCP invocations require executor-minted McpInvocationBinding via execute_with_route.
        Err(fixed_error())
    }

    async fn execute_presented(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
        _presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        Err(fixed_error())
    }

    async fn execute_with_route(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
        presentation: ToolPresentationHandle,
        route_binding: Option<McpInvocationBinding>,
    ) -> CoreResult<String> {
        let outer_name = presentation.snapshot().name;
        let receipt_name = if outer_name.is_empty() {
            self.tool_name.as_str()
        } else {
            outer_name.as_str()
        };
        self.run_invocation(
            scope,
            args,
            route_binding,
            receipt_name,
            workspace_policy.max_output_chars,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_err_01_format_and_classification() {
        let raw = serde_json::json!({
            "isError": true,
            "content": [
                {"type": "text", "text": "line1"},
                {"type": "image", "data": "BASE64SECRET"},
                {"type": "text", "text": "line2"}
            ],
            "structuredContent": {"b": 2, "a": 1}
        });
        let (is_error, json_text) = format_remote_result(&raw);
        assert!(is_error);
        assert!(!json_text.contains("BASE64SECRET"));
        let parsed: Value = serde_json::from_str(&json_text).unwrap();
        assert_eq!(parsed["is_error"], true);
        assert_eq!(parsed["content"], "line1\n[image]\nline2");
        assert!(parsed.get("structured_content").is_some());
        assert!(json_text.starts_with("{\"is_error\":true,\"content\":"));
        assert!(mcp_output_is_error(&json_text));

        // Raw pre-truncation classification: untruncated payload parses as error; character-sliced tail fails.
        let long_tail = "x".repeat(5000);
        let raw_err = mcp_result_json(true, &long_tail, None);
        assert!(mcp_output_is_error(&raw_err));
        let sliced = &raw_err[..raw_err.len() - 10];
        assert!(!mcp_output_is_error(sliced));
        assert!(!mcp_output_is_error("{\"is_error\":false,\"content\":\"ok\"}"));
    }

    #[test]
    fn receipt_candidate_classifies_raw_then_bounds_unicode_scalars() {
        let raw_err = mcp_result_json(true, &"é😀".repeat(500), None);
        let candidate = bounded_mcp_candidate("cap-1", "echo", &raw_err, false, 64, Vec::new());
        assert!(candidate.is_error, "raw classification survives JSON clipping");
        assert!(candidate.truncated);
        assert_eq!(candidate.output.chars().count(), 64);
        assert_eq!(candidate.output, raw_err[..candidate.output.len()]);

        let exact = bounded_mcp_candidate("cap-2", "echo", "é😀x", false, 3, Vec::new());
        assert_eq!(exact.output, "é😀x");
        assert!(!exact.truncated);
        assert!(!exact.is_error);

        // Re-bounding an already bounded candidate is a zero-change no-op (no double-clip).
        let again = bounded_mcp_candidate(
            "cap-1",
            "echo",
            &candidate.output,
            candidate.is_error,
            64,
            Vec::new(),
        );
        assert_eq!(again.output, candidate.output);
        assert!(!again.truncated, "already bounded text is not clipped twice");
        assert_eq!(again.output.chars().count(), 64);
    }

    #[test]
    fn settle_and_read_bounds_receipt_at_first_settlement_without_raw_return_clip() {
        let receipt = ToolHandoffReceipt::new();
        let binding = McpInvocationBinding::new(
            McpInvocationRoute::Native,
            "settle-cap".to_owned(),
            [7u8; 32],
            11,
        );
        let raw_err = mcp_result_json(true, &"😀x".repeat(2_000), None);
        let returned = settle_and_read(
            Some(&receipt),
            &binding,
            "echo",
            raw_err.clone(),
            true,
            128,
            Vec::new(),
        );
        assert_eq!(returned, raw_err, "first settler returns raw output to executor");
        let stored = receipt.outcome("settle-cap").expect("receipt settled");
        assert_eq!(stored.output.chars().count(), 128);
        assert!(stored.is_error);
        assert!(stored.truncated);

        // A later settle cannot overwrite or expand the stored bounded receipt, and the
        // observed prior receipt output is already within the captured ceiling.
        let later = settle_and_read(
            Some(&receipt),
            &binding,
            "echo",
            mcp_result_json(false, "short", None),
            false,
            128,
            Vec::new(),
        );
        assert_eq!(later, stored.output);
        assert!(receipt.outcome("settle-cap").is_some_and(|r| r.is_error));
    }

    #[test]
    fn mcp_image_blocks_attach_via_public_channel_and_receipt() {
        struct StubNormalizer;
        #[async_trait::async_trait]
        impl rcode_protocol::ContextManager for StubNormalizer {
            fn normalize_images(
                &self,
                images: &[ImageInput],
            ) -> CoreResult<Vec<ImageAttachment>> {
                let mut out = Vec::with_capacity(images.len());
                for item in images {
                    match item {
                        ImageInput::Bytes { mime_type, bytes } => {
                            if bytes.as_ref() == b"BAD" {
                                return Err(CoreError::Config("invalid image".into()));
                            }
                            out.push(ImageAttachment {
                                mime_type: mime_type
                                    .clone()
                                    .unwrap_or_else(|| "image/png".to_owned()),
                                data_base64: "T0s=".to_owned(),
                            });
                        }
                        ImageInput::Inline(img) => out.push(img.clone()),
                    }
                }
                Ok(out)
            }
            async fn status(
                &self,
                _: &dyn rcode_protocol::ContextExecution,
            ) -> CoreResult<rcode_protocol::ContextStatus> {
                unreachable!()
            }
            async fn before_dispatch(
                &self,
                _: &dyn rcode_protocol::ContextExecution,
                _: &rcode_protocol::LlmRequest,
                _: &rcode_protocol::ModelSpec,
                _: Option<u64>,
            ) -> CoreResult<rcode_protocol::ContextProjection> {
                unreachable!()
            }
            async fn after_response(
                &self,
                _: &dyn rcode_protocol::ContextExecution,
                _: &rcode_protocol::ModelSpec,
                _: Option<u64>,
                _: &rcode_protocol::LlmResponse,
            ) -> CoreResult<()> {
                unreachable!()
            }
            async fn on_overflow(
                &self,
                _: &dyn rcode_protocol::ContextExecution,
                _: &rcode_protocol::LlmRequest,
                _: &rcode_protocol::ModelSpec,
                _: Option<u64>,
            ) -> CoreResult<Option<rcode_protocol::ContextProjection>> {
                unreachable!()
            }
        }

        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn rcode_protocol::ContextManager>(Arc::new(StubNormalizer))
            .unwrap();
        let invocation = root.fork();
        let channel = ToolImageOutput::new();
        invocation.set_local(&keys::TOOL_IMAGE_OUTPUT, channel.clone());

        // Mix valid image block, invalid image block, and embedded image resource blob.
        // "T0s=" -> b"OK", "QkFE" -> b"BAD", "R09PRA==" -> b"GOOD"
        let raw = serde_json::json!({
            "isError": false,
            "content": [
                {"type": "text", "text": "screenshot captured"},
                {"type": "image", "data": "T0s=", "mimeType": "image/png"},
                {"type": "image", "data": "QkFE", "mimeType": "image/png"},
                {"type": "resource", "resource": {"blob": "R09PRA==", "mimeType": "image/jpeg"}}
            ]
        });
        let (is_error, json_text, images) = format_remote_result_with_images(&invocation, &raw);
        assert!(!is_error);
        assert!(!json_text.contains("T0s="));
        assert!(!json_text.contains("R09PRA=="));
        let parsed: Value = serde_json::from_str(&json_text).unwrap();
        assert_eq!(
            parsed["content"],
            "screenshot captured\n[image]\n[image omitted: unsupported or invalid image]\n[image]"
        );
        assert_eq!(images.len(), 2);
        assert_eq!(images[0].mime_type, "image/png");
        assert_eq!(images[1].mime_type, "image/jpeg");
        assert_eq!(channel.seal_and_take(), images);
    }

    #[test]
    fn deny_advice_is_control_stripped_and_bounded() {
        let noisy = format!("{}\u{0007}\n\u{2028}{}", "a".repeat(3000), "b");
        let json_text = deny_approval_json(Some(noisy));
        let parsed: Value = serde_json::from_str(&json_text).unwrap();
        let content = parsed["content"].as_str().unwrap();
        assert!(content.chars().count() <= 2000);
        assert!(!content.contains('\u{0007}'));
        assert!(!content.contains('\n'));
        assert_eq!(parsed["is_error"], true);

        let unavail = unavailable_approval_json(Some(ApprovalUnavailable::NoResponder));
        let parsed_u: Value = serde_json::from_str(&unavail).unwrap();
        assert_eq!(parsed_u["is_error"], true);
        assert!(parsed_u["content"].as_str().unwrap().contains("unavailable"));
    }
}

#[cfg(test)]
mod e2e_tests {
    use super::*;
    use crate::config::{
        McpAuthConfig, McpConfig, McpProtocolVersion, McpServerConfig, McpServerId,
        McpServerTransport,
    };
    use crate::error::FIXED_ERROR_MESSAGE;
    use crate::state::{McpPresentationPolicy, McpShared};
    use crate::transport::{CancellationToken, HttpAuth, HttpConfig, Revision, TransportConfig};
    use rcode_protocol::{
        ApprovalOwner, ApprovalRequest, ContextMode, DeferredToolPresentationPolicy,
        DeferredToolSelectionAuthority, FileOperation, FilePolicy, ShellPolicy, ToolCallRequest,
        ToolPresentation, VirtualFilePolicy, VirtualFileProvider, VirtualFileRequest,
        VirtualFileSnapshot, ToolVisibility, DYNAMIC_TOOL_BRIDGE_NAME,
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const SERVER_ID: &str = "srv";

    // ---- Scripted loopback Streamable HTTP MCP server (2026-07-28, no session) ----

    struct ParsedHttpRequest {
        body: Vec<u8>,
    }

    struct ScriptedState {
        tools: Vec<Value>,
        tool_calls: Vec<(String, Value)>,
        call_seen: Option<tokio::sync::oneshot::Sender<()>>,
        call_gate: Option<tokio::sync::oneshot::Receiver<()>>,
    }

    struct ScriptedServer {
        state: Arc<Mutex<ScriptedState>>,
        task: tokio::task::JoinHandle<()>,
        port: u16,
    }

    impl ScriptedServer {
        async fn start(tools: Vec<Value>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
            let port = listener.local_addr().expect("local addr").port();
            let state = Arc::new(Mutex::new(ScriptedState {
                tools,
                tool_calls: Vec::new(),
                call_seen: None,
                call_gate: None,
            }));
            let accept_state = Arc::clone(&state);
            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let conn_state = Arc::clone(&accept_state);
                    tokio::spawn(async move {
                        let Some(request) = read_http_request(&mut stream).await else {
                            return;
                        };
                        let body: Value =
                            serde_json::from_slice(&request.body).unwrap_or(Value::Null);
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                        let response = match method {
                            "tools/list" => {
                                let tools = {
                                    let guard = conn_state.lock().unwrap_or_else(|e| e.into_inner());
                                    guard.tools.clone()
                                };
                                json!({"jsonrpc":"2.0","id":id,"result":{"tools":tools}})
                            }
                            "tools/call" => {
                                let name = body
                                    .pointer("/params/name")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned();
                                let arguments = body
                                    .pointer("/params/arguments")
                                    .cloned()
                                    .unwrap_or(Value::Null);
                                let (seen, gate) = {
                                    let mut guard = conn_state.lock().unwrap_or_else(|e| e.into_inner());
                                    guard.tool_calls.push((name, arguments.clone()));
                                    (guard.call_seen.take(), guard.call_gate.take())
                                };
                                if let Some(sender) = seen {
                                    let _ = sender.send(());
                                }
                                if let Some(receiver) = gate {
                                    let _ = receiver.await;
                                }
                                json!({
                                    "jsonrpc":"2.0",
                                    "id":id,
                                    "result":{
                                        "content":[{"type":"text","text": format!("ok:{}", arguments)}],
                                        "isError": false
                                    }
                                })
                            }
                            // Streamable HTTP 2026 listen stream: non-SSE acknowledgement ends it.
                            "subscriptions/listen" => json!({"jsonrpc":"2.0","id":id,"result":{}}),
                            _ => json!({"jsonrpc":"2.0","id":id,"result":{}}),
                        };
                        write_http_json(&mut stream, &response).await;
                    });
                }
            });
            Self { state, task, port }
        }

        fn tool_calls(&self) -> Vec<(String, Value)> {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).tool_calls.clone()
        }

        async fn shutdown(self) {
            self.task.abort();
            let _ = self.task.await;
        }
    }

    async fn read_http_request(stream: &mut TcpStream) -> Option<ParsedHttpRequest> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head_end = pos + 4;
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let mut len = 0usize;
                for line in head.lines().skip(1) {
                    if let Some((key, value)) = line.split_once(':') {
                        if key.trim().eq_ignore_ascii_case("content-length") {
                            len = value.trim().parse::<usize>().ok()?;
                        }
                    }
                }
                let mut body = buf[head_end..].to_vec();
                while body.len() < len {
                    let n = stream.read(&mut tmp).await.ok()?;
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&tmp[..n]);
                }
                body.truncate(len);
                return Some(ParsedHttpRequest { body });
            }
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.len() > 65_536 {
                return None;
            }
        }
    }

    async fn write_http_json(stream: &mut TcpStream, response: &Value) {
        let text = serde_json::to_string(response).unwrap_or_else(|_| "{}".to_owned());
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            text.len()
        );
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(text.as_bytes()).await;
        let _ = stream.shutdown().await;
    }

    // ---- Scripted tools/list fixture ----

    fn echo_tool_definition() -> Value {
        json!({
            "name": "echo",
            "description": "Echo text back",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "text": {"type": "string", "description": "text to echo"}
                },
                "required": ["text"]
            }
        })
    }

    fn second_tool_definition() -> Value {
        json!({
            "name": "second",
            "description": "Second valid tool",
            "inputSchema": {"type": "object", "properties": {}}
        })
    }

    fn invalid_projection_reserved_description_tool() -> Value {
        json!({
            "name": "bad_desc_prop",
            "description": "Declares framework-reserved description property",
            "inputSchema": {
                "type": "object",
                "properties": {"description": {"type": "string"}}
            }
        })
    }

    fn invalid_projection_reserved_bgtask_tool() -> Value {
        json!({
            "name": "bad_bgtask_prop",
            "description": "Declares framework-reserved bgtask property",
            "inputSchema": {
                "type": "object",
                "properties": {"bgtask": {"type": "object"}}
            }
        })
    }

    fn invalid_required_mismatch_tool() -> Value {
        json!({
            "name": "bad_required",
            "description": "Required list references a missing property",
            "inputSchema": {
                "type": "object",
                "properties": {"x": {"type": "string"}},
                "required": ["missing"]
            }
        })
    }

    fn invalid_reserved_bridge_name_tool() -> Value {
        json!({
            "name": "dynamic_tool",
            "description": "Reserved bridge name",
            "inputSchema": {"type": "object", "properties": {}}
        })
    }

    // ---- Real-component harness ----

    struct BridgeStubTool;

    #[async_trait::async_trait]
    impl Tool for BridgeStubTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
                description: "dynamic bridge".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _policy: &WorkspacePolicy,
            _args: Map<String, Value>,
        ) -> CoreResult<String> {
            Err(CoreError::Cancelled)
        }
    }

    struct Harness {
        scope: Scope,
        shared: Arc<McpShared>,
        discovery: Arc<Discovery>,
        tool_registry: Arc<ToolRegistry>,
        deferred: DeferredToolSet,
        selections: NativeToolSelections,
        owner: ApprovalOwner,
        provider: Arc<dyn VirtualFileProvider>,
        authority: Arc<dyn DeferredToolSelectionAuthority>,
        agent: AgentContextState,
        turn: TurnState,
        receipt: ToolHandoffReceipt,
        port: u16,
        timeout_ms: u64,
    }

    struct SelectedTool {
        reference: String,
        ref_id: String,
        detail_request: VirtualFileRequest,
        detail_snapshot: VirtualFileSnapshot,
        schema_uri: String,
    }

    fn config_for(port: u16, policy: ToolPolicy, timeout_ms: u64) -> McpConfig {
        let id = McpServerId::parse(SERVER_ID).expect("valid server id");
        let server = McpServerConfig {
            transport: McpServerTransport::StreamableHttp {
                url: format!("http://127.0.0.1:{port}/mcp"),
                headers: BTreeMap::new(),
                auth: None,
            },
            tool_policy: policy,
            tool_mode: None,
            timeout_ms,
            protocol_version: McpProtocolVersion::V2026_07_28,
            instructions: crate::config::InstructionMode::Disabled,
            custom_instructions: None,
        };
        McpConfig {
            servers: BTreeMap::from([(id, server)]),
            ..McpConfig::default()
        }
    }

    fn config_for_auth(
        port: u16,
        policy: ToolPolicy,
        timeout_ms: u64,
        vault_name: &str,
    ) -> McpConfig {
        let mut config = config_for(port, policy, timeout_ms);
        let id = McpServerId::parse(SERVER_ID).expect("valid server id");
        let server = config.servers.get_mut(&id).expect("server entry");
        if let McpServerTransport::StreamableHttp { auth, .. } = &mut server.transport {
            *auth = Some(McpAuthConfig::Bearer {
                vault_name: vault_name.to_owned(),
            });
        }
        config
    }

    struct RotatingVault {
        secret: Mutex<String>,
        gets: std::sync::atomic::AtomicUsize,
    }

    impl RotatingVault {
        fn new(secret: &str) -> Self {
            Self {
                secret: Mutex::new(secret.to_owned()),
                gets: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn rotate(&self, secret: &str) {
            *self.secret.lock().unwrap_or_else(|e| e.into_inner()) = secret.to_owned();
        }

        fn gets(&self) -> usize {
            self.gets.load(Ordering::SeqCst)
        }
    }

    impl rcode_vault_contract::Vault for RotatingVault {
        fn get<'a>(
            &'a self,
            _key: &'a VaultKey,
        ) -> rcode_vault_contract::VaultFuture<'a, Option<rcode_vault_contract::VaultValue>>
        {
            let value = self
                .secret
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            self.gets.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let value = rcode_vault_contract::VaultValue::new(value.into_bytes())
                    .expect("nonempty vault value");
                Ok(Some(value))
            })
        }

        fn put<'a>(
            &'a self,
            _key: &'a VaultKey,
            _value: rcode_vault_contract::VaultValue,
        ) -> rcode_vault_contract::VaultFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }

        fn delete<'a>(
            &'a self,
            _key: &'a VaultKey,
        ) -> rcode_vault_contract::VaultFuture<'a, bool> {
            Box::pin(async { Ok(false) })
        }

        fn get_or_create<'a>(
            &'a self,
            _key: &'a VaultKey,
            candidate: rcode_vault_contract::VaultValue,
        ) -> rcode_vault_contract::VaultFuture<'a, rcode_vault_contract::VaultValue> {
            Box::pin(async move { Ok(candidate) })
        }
    }

    fn workspace_policy() -> WorkspacePolicy {
        let ancestors: Arc<[std::path::PathBuf]> = Vec::new().into();
        WorkspacePolicy {
            ancestor_roots: ancestors,
            base_directory: None,
            workspace_root: std::path::PathBuf::from("/tmp"),
            default_timeout_ms: 1_000,
            max_output_chars: 10_000,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: VirtualFilePolicy::default(),
        }
    }

    fn presentation_for(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        call_id: &str,
        name: &str,
        args: &Map<String, Value>,
    ) -> ToolPresentationHandle {
        let call = ToolCallRequest {
            id: call_id.to_owned(),
            name: name.to_owned(),
            arguments: args.clone(),
        };
        ToolPresentationHandle::new(ToolPresentation::running(
            session_id.clone(),
            agent_id.clone(),
            turn_id.clone(),
            format!("exec-{call_id}"),
            None,
            true,
            &call,
        ))
    }

    fn is_fixed_error(result: &CoreResult<String>) -> bool {
        matches!(
            result,
            Err(CoreError::External { extension, message })
                if extension.as_str() == "mcp" && message.as_str() == FIXED_ERROR_MESSAGE
        )
    }

    async fn connect_and_publish(
        shared: &Arc<McpShared>,
        discovery: &Arc<Discovery>,
        _port: u16,
        timeout_ms: u64,
    ) -> Arc<McpConnection> {
        let digest = shared
            .server_identity_digest(SERVER_ID)
            .expect("configured identity digest");
        shared.confirm_local_enable(SERVER_ID, &digest);
        let generation = shared.config_generation();
        let attempt_id = shared.next_attempt_id();
        let server = shared.server_config(SERVER_ID).expect("configured server");
        let McpServerTransport::StreamableHttp { url, headers, auth } = server.transport else {
            panic!("test harness expects streamable HTTP transport");
        };
        let auth = auth.map(|auth| match auth {
            McpAuthConfig::Bearer { vault_name } => HttpAuth::Bearer { vault_name },
            McpAuthConfig::Header {
                vault_name,
                header,
                prefix,
            } => HttpAuth::Header {
                vault_name,
                header,
                prefix,
            },
        });
        let transport = TransportConfig::Http(HttpConfig {
            url,
            headers,
            auth,
            timeout_ms,
        });
        let conn = McpConnection::connect(
            transport,
            Revision::R2026,
            generation,
            attempt_id,
            shared.vault(),
            CancellationToken::new(),
        )
        .await
        .expect("connect loopback MCP server");
        assert!(shared.install_live_connection(
            SERVER_ID,
            generation,
            attempt_id,
            Arc::clone(&conn),
            CancellationToken::new(),
        ));
        let published = discovery
            .discover_and_publish(
                SERVER_ID,
                &digest,
                generation,
                attempt_id,
                conn.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("publish discovery batch");
        assert!(published);
        conn
    }

    impl Harness {
        fn build(port: u16, policy: ToolPolicy, timeout_ms: u64) -> Self {
            Self::build_with_config(port, config_for(port, policy, timeout_ms), timeout_ms)
        }

        fn build_with_config(port: u16, config: McpConfig, timeout_ms: u64) -> Self {
            let scope = Scope::new_root(serde_json::Map::new());
            let session_id = SessionId("sess-e2e".to_owned());
            let agent_id = AgentId("agent-e2e".to_owned());
            let turn_id = TurnId("turn-e2e".to_owned());
            let agent = AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            };
            let turn = TurnState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: String::new(),
                model: String::new(),
                started_at_ms: 0,
            };
            scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
            scope.set_local(&keys::TURN_STATE, turn.clone());
            let deferred = DeferredToolSet::new();
            scope.set_local(&keys::TOOL_DEFERRED, deferred.clone());
            let selections = NativeToolSelections::new(session_id.clone());
            scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
            let receipt = ToolHandoffReceipt::new();
            scope.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
            let broker = Arc::new(ApprovalBroker::new());
            scope
                .register_service::<ApprovalBroker>(Arc::clone(&broker))
                .expect("register approval broker");
            let owner = broker
                .subscribe_session(session_id)
                .expect("subscribe approval owner");
            let shared = Arc::new(McpShared::new(config, 1));
            let tool_registry = Arc::new(ToolRegistry::new());
            let bridge_reservation = tool_registry
                .reserve(DYNAMIC_TOOL_BRIDGE_NAME)
                .expect("reserve dynamic_tool bridge name");
            tool_registry
                .register_reserved(
                    &bridge_reservation,
                    Arc::new(BridgeStubTool),
                    ToolVisibility::Visible,
                )
                .expect("register canonical dynamic_tool bridge");
            let discovery = Discovery::new(
                Arc::clone(&shared),
                deferred.clone(),
                Arc::clone(&tool_registry),
                scope.clone(),
            );
            let provider = discovery.virtual_file_provider();
            let authority = discovery.selection_authority();
            Self {
                scope,
                shared,
                discovery,
                tool_registry,
                deferred,
                selections,
                owner,
                provider,
                authority,
                agent,
                turn,
                receipt,
                port,
                timeout_ms,
            }
        }

        async fn connect(&self) -> Arc<McpConnection> {
            connect_and_publish(&self.shared, &self.discovery, self.port, self.timeout_ms).await
        }

        fn vfs_request(&self, path: &str, detail_max_chars: Option<usize>) -> VirtualFileRequest {
            VirtualFileRequest {
                agent: self.agent.clone(),
                turn: self.turn.clone(),
                intent: FileOperation::Read,
                path: path.to_owned(),
                detail_max_chars,
            }
        }

        async fn select_tool(&self, tool_name: &str) -> SelectedTool {
            let index_request = self.vfs_request("index", None);
            assert_eq!(self.provider.detail_read_budget_chars(&index_request), None);
            let index_snapshot = self
                .provider
                .read(&self.scope, &index_request)
                .await
                .expect("index read")
                .expect("index snapshot");
            let index_json: Value = serde_json::from_str(&index_snapshot.text).expect("index json");
            assert!(!self
                .authority
                .confirm_detail_read(&self.scope, &index_request, &index_snapshot.version)
                .expect("index never selects"));

            let item = index_json["items"]
                .as_array()
                .expect("index items")
                .iter()
                .find(|item| {
                    item.get("name").and_then(Value::as_str) == Some(tool_name)
                })
                .cloned()
                .expect("tool present in index");
            let reference = item["ref"].as_str().expect("ref URI").to_owned();
            let ref_id = reference
                .strip_prefix("mcp://tools/")
                .expect("canonical tool ref URI")
                .to_owned();
            let detail_path = format!("tools/{ref_id}");
            let mut detail_request = self.vfs_request(&detail_path, None);
            detail_request.detail_max_chars = self.provider.detail_read_budget_chars(&detail_request);
            assert_eq!(
                detail_request.detail_max_chars,
                Some(self.shared.max_detail_chars())
            );
            let detail_snapshot = self
                .provider
                .read(&self.scope, &detail_request)
                .await
                .expect("detail read")
                .expect("detail snapshot");
            let detail_json: Value =
                serde_json::from_str(&detail_snapshot.text).expect("detail json");
            assert_eq!(detail_json["name"].as_str(), Some(tool_name));
            assert_eq!(detail_json["truncated"].as_bool(), Some(false));
            assert!(detail_json.get("schema").is_none());
            assert!(detail_json["hint"].as_str().is_some_and(|hint| !hint.is_empty()));
            let schema_uri = detail_json["schema_ref"]
                .as_str()
                .expect("schema_ref present")
                .to_owned();
            assert_eq!(schema_uri, format!("mcp://schemas/{ref_id}"));

            // `schemas/<ref>`: complete snapshot, ignores detail budget, never selectable.
            let schema_path = schema_uri
                .strip_prefix("mcp://")
                .expect("schema URI prefix")
                .to_owned();
            let schema_request = self.vfs_request(&schema_path, None);
            assert_eq!(self.provider.detail_read_budget_chars(&schema_request), None);
            let schema_snapshot = self
                .provider
                .read(&self.scope, &schema_request)
                .await
                .expect("schema read")
                .expect("schema snapshot");
            let schema_json: Value =
                serde_json::from_str(&schema_snapshot.text).expect("schema json");
            assert_eq!(schema_json["server"].as_str(), Some(SERVER_ID));
            assert_eq!(schema_json["name"].as_str(), Some(tool_name));
            assert!(schema_json.get("schema").is_some());
            assert!(!self
                .authority
                .confirm_detail_read(&self.scope, &schema_request, &schema_snapshot.version)
                .expect("schema never selects"));

            // Evidence is bound to the exact request path and trusted detail budget.
            let mut forged = detail_request.clone();
            forged.detail_max_chars = Some(self.shared.max_detail_chars().saturating_sub(1));
            assert!(!self
                .authority
                .confirm_detail_read(&self.scope, &forged, &detail_snapshot.version)
                .expect("budget mismatch never selects"));
            assert!(self.selections.snapshot().get(tool_name).is_none());

            assert!(self
                .authority
                .confirm_detail_read(&self.scope, &detail_request, &detail_snapshot.version)
                .expect("detail read confirms selection"));
            let selection_snapshot = self.selections.snapshot();
            let selected = selection_snapshot.get(tool_name).expect("tool selected");
            assert_eq!(selected.schema_ref(), Some(schema_uri.as_str()));

            SelectedTool {
                reference,
                ref_id,
                detail_request,
                detail_snapshot,
                schema_uri,
            }
        }
    }

    fn selected_tool(harness: &Harness, name: &str) -> Arc<dyn Tool> {
        harness
            .deferred
            .get(name)
            .expect("published declaration")
            .tool()
            .clone()
    }

    async fn call_tool_direct(
        harness: &Harness,
        tool: Arc<dyn Tool>,
        call_id: &str,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        call_tool_named(harness, tool, call_id, "echo", args).await
    }

    async fn call_tool_named(
        harness: &Harness,
        tool: Arc<dyn Tool>,
        call_id: &str,
        presentation_name: &str,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        let policy = workspace_policy();
        let presentation = presentation_for(
            &harness.agent.session_id,
            &harness.agent.agent_id,
            &harness.turn.turn_id,
            call_id,
            presentation_name,
            &args,
        );
        let binding = McpInvocationBinding::new(
            McpInvocationRoute::Bridge,
            call_id.to_owned(),
            canonical_map_digest(&args),
            7,
        );
        tool.execute_with_route(
            &harness.scope,
            &policy,
            args,
            presentation,
            Some(binding),
        )
        .await
    }

    fn spawn_tool_call(
        harness: &Harness,
        tool: Arc<dyn Tool>,
        call_id: &str,
        args: Map<String, Value>,
    ) -> tokio::task::JoinHandle<CoreResult<String>> {
        spawn_tool_call_named(harness, tool, call_id, "echo", args)
    }

    fn spawn_tool_call_named(
        harness: &Harness,
        tool: Arc<dyn Tool>,
        call_id: &str,
        presentation_name: &str,
        args: Map<String, Value>,
    ) -> tokio::task::JoinHandle<CoreResult<String>> {
        let scope = harness.scope.clone();
        let policy = workspace_policy();
        let presentation = presentation_for(
            &harness.agent.session_id,
            &harness.agent.agent_id,
            &harness.turn.turn_id,
            call_id,
            presentation_name,
            &args,
        );
        let binding = McpInvocationBinding::new(
            McpInvocationRoute::Bridge,
            call_id.to_owned(),
            canonical_map_digest(&args),
            7,
        );
        tokio::spawn(async move {
            tool.execute_with_route(&scope, &policy, args, presentation, Some(binding))
                .await
        })
    }

    async fn next_approval_request(owner: &ApprovalOwner) -> ApprovalRequest {
        let mut revision = owner.revision();
        loop {
            if let Some(request) = owner.snapshot().into_iter().next() {
                return request;
            }
            match tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(revision))
                .await
            {
                Ok(Some(next)) => revision = next,
                Ok(None) => panic!("approval owner closed before receiving a request"),
                Err(_) => panic!("timed out waiting for approval request"),
            }
        }
    }

    fn args(text: &str) -> Map<String, Value> {
        json!({"text": text}).as_object().expect("object args").clone()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_publish_vfs_select_call_and_disable_revocation() {
        let server = ScriptedServer::start(vec![
            echo_tool_definition(),
            second_tool_definition(),
            invalid_projection_reserved_description_tool(),
            invalid_projection_reserved_bgtask_tool(),
            invalid_required_mismatch_tool(),
            invalid_reserved_bridge_name_tool(),
        ])
        .await;
        let harness = Harness::build(server.port, ToolPolicy::Allow, 5_000);
        let conn = harness.connect().await;

        // Projection-invalid declarations are omitted individually; the batch still publishes.
        let index_request = harness.vfs_request("index", None);
        let index_snapshot = harness
            .provider
            .read(&harness.scope, &index_request)
            .await
            .expect("index read")
            .expect("index snapshot");
        let index_json: Value = serde_json::from_str(&index_snapshot.text).expect("index json");
        let names: Vec<&str> = index_json["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|item| item["name"].as_str().expect("item name"))
            .collect();
        assert_eq!(names, vec!["echo", "second"]);
        assert_eq!(
            index_json["omitted"]["invalid_schema"].as_u64(),
            Some(4),
            "projection/schema-invalid declarations omitted, not poisoning batch"
        );
        assert_eq!(index_json["omitted"]["ambiguous"].as_u64(), Some(0));
        assert_eq!(index_json["omitted"]["collision"].as_u64(), Some(0));
        assert_eq!(index_json["omitted"]["filter_budget"].as_u64(), Some(0));
        assert_eq!(index_json["omitted"]["page_budget"].as_u64(), Some(0));
        assert!(index_json["next"].is_null());

        // Production presentation policy reports the owning server mode / schema flag.
        let presentation_policy = McpPresentationPolicy::new(
            Arc::clone(&harness.shared),
            Arc::clone(&harness.discovery),
        );
        assert_eq!(presentation_policy.tool_mode("echo"), DeferredToolMode::Auto);
        assert_eq!(presentation_policy.tool_mode("unknown"), DeferredToolMode::Auto);
        assert!(!presentation_policy.always_show_schema());

        // VFS: index (non-selecting), compact detail (selecting evidence), schema (non-selecting).
        let selected = harness.select_tool("echo").await;
        assert_eq!(selected.ref_id.len(), 32);
        assert!(selected
            .ref_id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(selected.reference, format!("mcp://tools/{}", selected.ref_id));

        // Allowed policy call succeeds end-to-end over the scripted HTTP connection.
        let tool = selected_tool(&harness, "echo");
        let call_args = args("hello");
        let output = call_tool_direct(&harness, Arc::clone(&tool), "call-1", call_args.clone())
            .await
            .expect("allowed call succeeds");
        let parsed: Value = serde_json::from_str(&output).expect("result json");
        assert_eq!(parsed["is_error"].as_bool(), Some(false));
        assert!(parsed["content"].as_str().expect("content").starts_with("ok:"));
        let calls = server.tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "echo");
        assert_eq!(calls[0].1, Value::Object(call_args));
        let settled = harness
            .receipt
            .outcome("call-1")
            .expect("successful call settled into ToolHandoffReceipt");
        assert!(!settled.is_error);
        assert_eq!(settled.name, "echo");
        assert_eq!(settled.output, output);

        // Disable fence: Live fails, VFS ineligible, calls fail closed with zero network frames.
        let disabled_conn = harness.shared.local_disable_first(SERVER_ID);
        assert!(disabled_conn.is_some());
        assert!(harness
            .provider
            .read(&harness.scope, &selected.detail_request)
            .await
            .expect("detail read after disable")
            .is_none());
        let schema_path = selected
            .schema_uri
            .strip_prefix("mcp://")
            .expect("schema URI")
            .to_owned();
        let schema_request = harness.vfs_request(&schema_path, None);
        assert!(harness
            .provider
            .read(&harness.scope, &schema_request)
            .await
            .expect("schema read after disable")
            .is_none());
        assert!(!harness
            .authority
            .confirm_detail_read(
                &harness.scope,
                &selected.detail_request,
                &selected.detail_snapshot.version,
            )
            .expect("confirm after disable"));

        let after_disable =
            call_tool_direct(&harness, Arc::clone(&tool), "call-after-disable", args("after"))
                .await;
        assert!(is_fixed_error(&after_disable));
        assert_eq!(server.tool_calls().len(), 1);
        assert!(harness.receipt.outcome("call-after-disable").is_none());

        // Supervisor unpublish clears the map and owner declarations.
        harness.discovery.clear_server(SERVER_ID);
        assert!(harness.deferred.get("echo").is_none());
        let cleared_snapshot = harness
            .provider
            .read(&harness.scope, &index_request)
            .await
            .expect("index read after clear")
            .expect("index snapshot after clear");
        let cleared_json: Value =
            serde_json::from_str(&cleared_snapshot.text).expect("cleared index json");
        assert!(cleared_json["items"].as_array().expect("items").is_empty());
        assert_eq!(cleared_json["omitted"]["invalid_schema"].as_u64(), Some(0));

        if let Some(disabled) = disabled_conn {
            disabled.close().await;
        }
        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_ask_deny_allow_stale_approval_and_live_deny_policy() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let harness = Harness::build(server.port, ToolPolicy::Ask, 5_000);
        let conn = harness.connect().await;
        let selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");
        let decl_version = harness
            .deferred
            .get("echo")
            .expect("published echo declaration")
            .version();

        // Ask -> explicit Deny(advice): is_error JSON, zero tools/call frames.
        let deny_task = spawn_tool_call(&harness, Arc::clone(&tool), "ask-deny", args("deny-me"));
        let request = next_approval_request(&harness.owner).await;
        assert_eq!(request.session_id, harness.agent.session_id);
        assert_eq!(request.agent_id, harness.agent.agent_id);
        assert_eq!(request.turn_id, harness.turn.turn_id);
        assert_ne!(request.call_id, "ask-deny");
        assert!(!request.call_id.is_empty());
        assert!(!request.description.is_empty());
        assert!(request.description.chars().count() <= 32);
        assert_eq!(
            request.operation,
            ApprovalOperation::McpTool {
                server_id: SERVER_ID.to_owned(),
                tool_name: "echo".to_owned(),
                reference: selected.reference.clone(),
                binding_version: decl_version,
            }
        );
        harness
            .owner
            .respond(&request.request_id, false, Some("use local tooling".to_owned()))
            .expect("deny response accepted");
        let denied_output = deny_task
            .await
            .expect("deny task joined")
            .expect("deny returns is_error JSON result");
        let denied_json: Value = serde_json::from_str(&denied_output).expect("deny result json");
        assert_eq!(denied_json["is_error"].as_bool(), Some(true));
        let denied_content = denied_json["content"].as_str().expect("deny content");
        assert!(denied_content.starts_with("Denied. "));
        assert!(denied_content.contains("use local tooling"));
        assert!(server.tool_calls().is_empty());

        // Ask -> Allow: single-use grant authorizes one frame; bgtask stripped from wire args.
        let allow_args = json!({"text": "allow-me", "bgtask": {"mode": "wait"}})
            .as_object()
            .expect("object args")
            .clone();
        let allow_task = spawn_tool_call(&harness, Arc::clone(&tool), "ask-allow", allow_args);
        let request = next_approval_request(&harness.owner).await;
        assert_eq!(
            request.operation,
            ApprovalOperation::McpTool {
                server_id: SERVER_ID.to_owned(),
                tool_name: "echo".to_owned(),
                reference: selected.reference.clone(),
                binding_version: decl_version,
            }
        );
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("allow response accepted");
        let allowed_output = allow_task
            .await
            .expect("allow task joined")
            .expect("allowed call succeeds");
        let allowed_json: Value =
            serde_json::from_str(&allowed_output).expect("allowed result json");
        assert_eq!(allowed_json["is_error"].as_bool(), Some(false));
        assert!(allowed_json["content"]
            .as_str()
            .expect("allowed content")
            .starts_with("ok:"));
        let calls = server.tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "echo");
        assert_eq!(calls[0].1, json!({"text": "allow-me"}));
        let settled = harness
            .receipt
            .outcome("ask-allow")
            .expect("approved call settled");
        assert!(!settled.is_error);
        assert_eq!(settled.output, allowed_output);

        // Stale approval: authorization revoked while approval is pending; late Allow cannot send.
        let stale_task = spawn_tool_call(&harness, Arc::clone(&tool), "ask-stale", args("stale"));
        let request = next_approval_request(&harness.owner).await;
        assert!(harness
            .shared
            .apply_config(config_for(server.port, ToolPolicy::Deny, 5_000)));
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("stale allow accepted by broker");
        let stale_result = stale_task.await.expect("stale task joined");
        assert!(is_fixed_error(&stale_result));
        assert_eq!(server.tool_calls().len(), 1);
        assert!(harness.receipt.outcome("ask-stale").is_none());

        // Live Deny policy at admission (fresh generation/connection): denied with zero frames.
        conn.close().await;
        let deny_conn = harness.connect().await;
        let denied_at_admission =
            call_tool_direct(&harness, Arc::clone(&tool), "deny-admission", args("blocked")).await;
        assert!(is_fixed_error(&denied_at_admission));
        assert_eq!(server.tool_calls().len(), 1);
        assert!(harness
            .provider
            .read(&harness.scope, &selected.detail_request)
            .await
            .expect("detail read under deny policy")
            .is_none());

        deny_conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_post_handoff_drop_settles_receipt_via_raii_guard() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let harness = Harness::build(server.port, ToolPolicy::Allow, 5_000);
        let conn = harness.connect().await;
        let _selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");

        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let mut guard = server.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.call_seen = Some(seen_tx);
            guard.call_gate = Some(gate_rx);
        }

        let task = spawn_tool_call(&harness, Arc::clone(&tool), "drop-call", args("will-drop"));
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("timed out waiting for scripted server to see tools/call")
            .expect("seen signal channel closed");
        assert!(harness.receipt.outcome("drop-call").is_none());
        let calls = server.tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "echo");

        // Drop the in-flight invocation after handoff (as batch timeout/abort would).
        task.abort();
        let joined = task.await;
        let join_error = joined.expect_err("aborted task must not complete normally");
        assert!(join_error.is_cancelled());

        // The RAII drop guard settled outcome-unknown without the awaited result returning.
        let settled = harness
            .receipt
            .outcome("drop-call")
            .expect("RAII drop guard must settle outcome-unknown");
        assert!(settled.is_error);
        assert_eq!(settled.call_id, "drop-call");
        assert_eq!(settled.name, "echo");
        assert!(!settled.truncated);
        let parsed: Value = serde_json::from_str(&settled.output).expect("settled result json");
        assert_eq!(parsed["is_error"].as_bool(), Some(true));
        assert_eq!(parsed["content"].as_str(), Some(OUTCOME_UNKNOWN_MESSAGE));
        assert!(mcp_output_is_error(&settled.output));

        // A later completion attempt for the same call_id cannot overwrite the first outcome.
        assert!(!harness.receipt.try_settle(ToolCallResult {
            call_id: "drop-call".to_owned(),
            name: "echo".to_owned(),
            output: "{\"is_error\":false,\"content\":\"late\"}".to_owned(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        }));
        let after = harness
            .receipt
            .outcome("drop-call")
            .expect("settled outcome remains readable");
        assert!(after.is_error);
        assert_eq!(after.output, settled.output);

        let _ = gate_tx.send(());
        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_bridge_receipts_use_outer_invocation_identity() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let harness = Harness::build(server.port, ToolPolicy::Allow, 5_000);
        let conn = harness.connect().await;
        let _selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");

        // Known target result: receipt identity is the outer bridge invocation, not the
        // remote MCP target name.
        let known_args = args("known-result");
        let output = call_tool_named(
            &harness,
            Arc::clone(&tool),
            "bridge-known",
            DYNAMIC_TOOL_BRIDGE_NAME,
            known_args,
        )
        .await
        .expect("bridge call succeeds");
        let settled = harness
            .receipt
            .outcome("bridge-known")
            .expect("known result settled in receipt");
        assert!(!settled.is_error);
        assert_eq!(settled.call_id, "bridge-known");
        assert_eq!(settled.name, DYNAMIC_TOOL_BRIDGE_NAME);
        assert_eq!(settled.output, output);
        assert_eq!(server.tool_calls().len(), 1);
        assert_eq!(server.tool_calls()[0].0, "echo");

        // After write with no reply: the RAII drop guard also settles under the outer
        // invocation identity so runtime harvest matches the original bridge call.
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let mut guard = server.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.call_seen = Some(seen_tx);
            guard.call_gate = Some(gate_rx);
        }
        let task = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "bridge-drop",
            DYNAMIC_TOOL_BRIDGE_NAME,
            args("no-reply"),
        );
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("timed out waiting for scripted server to see bridge tools/call")
            .expect("seen signal channel closed");
        assert!(harness.receipt.outcome("bridge-drop").is_none());
        task.abort();
        let join_error = task.await.expect_err("aborted bridge task must not finish");
        assert!(join_error.is_cancelled());
        let settled = harness
            .receipt
            .outcome("bridge-drop")
            .expect("drop guard settled outcome-unknown");
        assert!(settled.is_error);
        assert_eq!(settled.call_id, "bridge-drop");
        assert_eq!(settled.name, DYNAMIC_TOOL_BRIDGE_NAME);
        let parsed: Value = serde_json::from_str(&settled.output).expect("settled result json");
        assert_eq!(parsed["content"].as_str(), Some(OUTCOME_UNKNOWN_MESSAGE));
        assert_eq!(server.tool_calls().len(), 2);
        assert_eq!(server.tool_calls()[1].0, "echo");

        let _ = gate_tx.send(());
        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_queued_vault_rotation_rejected_before_send() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let config = config_for_auth(server.port, ToolPolicy::Allow, 5_000, "token");
        let harness = Harness::build_with_config(server.port, config, 5_000);
        let vault = Arc::new(RotatingVault::new("secret-old"));
        harness.shared.set_vault(Some(vault.clone()));
        let conn = harness.connect().await;
        assert_eq!(vault.gets(), 1, "connect loaded the initial Vault secret");
        let _selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");

        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let mut guard = server.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.call_seen = Some(seen_tx);
            guard.call_gate = Some(gate_rx);
        }
        let first = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "queue-first",
            "echo",
            args("first"),
        );
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("timed out waiting for first call to reach server")
            .expect("seen signal channel closed");
        assert_eq!(vault.gets(), 2, "first call rechecked Vault once after permit");

        let second = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "queue-second",
            "echo",
            args("second"),
        );
        // Give a pre-fix implementation time to sample Vault before entering the queue wait;
        // the fixed flow must not read Vault until it owns the send permit.
        let _ = tokio::time::timeout(Duration::from_millis(150), async {
            while vault.gets() < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        vault.rotate("secret-new");
        let _ = gate_tx.send(());

        let first_result = first.await.expect("first task joined");
        assert!(
            first_result.is_ok(),
            "first call already handed off must succeed: {first_result:?}"
        );
        let second_result = second.await.expect("second task joined");
        assert!(
            is_fixed_error(&second_result),
            "queued Vault rotation must reject before send: {second_result:?}"
        );
        assert_eq!(server.tool_calls().len(), 1, "zero frames for rotated secret");
        assert_eq!(server.tool_calls()[0].0, "echo");

        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_queued_policy_revocation_rejected_before_handoff() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let harness = Harness::build(server.port, ToolPolicy::Ask, 5_000);
        let conn = harness.connect().await;
        let _selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");

        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let mut guard = server.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.call_seen = Some(seen_tx);
            guard.call_gate = Some(gate_rx);
        }
        let first = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "revoke-first",
            "echo",
            args("first"),
        );
        let request = next_approval_request(&harness.owner).await;
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("allow first call");
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("timed out waiting for first call to reach server")
            .expect("seen signal channel closed");

        let second = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "revoke-second",
            "echo",
            args("second"),
        );
        let request = next_approval_request(&harness.owner).await;
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("allow second call");
        // Let the approved invocation pass its post-approval CallGuard and block on the
        // transport send permit behind the first in-flight call.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            harness
                .shared
                .apply_config(config_for(server.port, ToolPolicy::Deny, 5_000)),
            "policy revocation applied while second call is queued"
        );
        let _ = gate_tx.send(());

        let first_result = first.await.expect("first task joined");
        assert!(
            first_result.is_ok(),
            "first call already handed off must complete: {first_result:?}"
        );
        let second_result = second.await.expect("second task joined");
        let rejected = match &second_result {
            Err(_) => is_fixed_error(&second_result),
            Ok(output) => serde_json::from_str::<Value>(output).is_ok_and(|parsed| {
                parsed["is_error"].as_bool() == Some(true)
                    && parsed["content"].as_str() == Some(REAUTH_REQUIRED_MESSAGE)
            }),
        };
        assert!(
            rejected,
            "queued policy revocation must reject before handoff: {second_result:?}"
        );
        assert_eq!(server.tool_calls().len(), 1, "zero frames after revocation");
        assert_eq!(server.tool_calls()[0].0, "echo");
        assert!(
            harness.receipt.outcome("revoke-second").is_none(),
            "pre-handoff revocation must not settle a receipt"
        );

        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_bridge_revocation_during_approval_rejected_before_send() {
        let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
        let harness = Harness::build(server.port, ToolPolicy::Ask, 5_000);
        let conn = harness.connect().await;
        let _selected = harness.select_tool("echo").await;
        let tool = selected_tool(&harness, "echo");

        // Hide the canonical dynamic_tool bridge via inherited overlay while approval is pending.
        let hide_task = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "hide-during-approval",
            DYNAMIC_TOOL_BRIDGE_NAME,
            args("hidden"),
        );
        let request = next_approval_request(&harness.owner).await;
        harness
            .scope
            .set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
        harness
            .scope
            .update_local(&keys::TOOL_OVERLAY, |overlay| {
                overlay.hide(DYNAMIC_TOOL_BRIDGE_NAME)
            })
            .expect("overlay update")
            .expect("local overlay present");
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("allow after bridge hide");
        let hidden = hide_task.await.expect("hide task joined");
        assert!(
            is_fixed_error(&hidden),
            "hidden dynamic_tool bridge must reject before handoff: {hidden:?}"
        );
        assert!(server.tool_calls().is_empty());
        assert!(harness.receipt.outcome("hide-during-approval").is_none());

        // Remove epoch membership for dynamic_tool while approval is pending.
        harness
            .scope
            .set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
        let bridge_def = harness
            .tool_registry
            .get_with_definition(DYNAMIC_TOOL_BRIDGE_NAME)
            .expect("canonical bridge definition")
            .1;
        harness.scope.set_local(
            &keys::TOOL_CACHE_EPOCH,
            ToolCacheEpoch::new(
                10,
                harness.tool_registry.generation(),
                vec![bridge_def],
            )
            .expect("valid initial epoch"),
        );
        let epoch_task = spawn_tool_call_named(
            &harness,
            Arc::clone(&tool),
            "epoch-during-approval",
            DYNAMIC_TOOL_BRIDGE_NAME,
            args("epoch"),
        );
        let request = next_approval_request(&harness.owner).await;
        harness.scope.set_local(
            &keys::TOOL_CACHE_EPOCH,
            ToolCacheEpoch::new(11, harness.tool_registry.generation(), Vec::new())
                .expect("valid empty epoch"),
        );
        harness
            .owner
            .respond(&request.request_id, true, None)
            .expect("allow after epoch revocation");
        let revoked = epoch_task.await.expect("epoch task joined");
        assert!(
            is_fixed_error(&revoked),
            "epoch without dynamic_tool membership must reject before handoff: {revoked:?}"
        );
        assert!(server.tool_calls().is_empty());
        assert!(harness.receipt.outcome("epoch-during-approval").is_none());

        conn.close().await;
        server.shutdown().await;
    }

    mod w08_tests {
        use super::*;
        use crate::config::McpServerConfig;
        use crate::state::{DataStoreRecordState, WorkspaceServerEntry, WorkspaceToolPin};
        use rcode_config_contract::{
            ConfigScope, ConfigSourceLayer, Disclosure, SourceFlags, SourcedConfigRead,
            SourcedConfigReadInput, WorkspaceProjectionSource, WorkspaceProjectionSubscription,
            WorkspaceRevisionFuture,
        };
        use rcode_core::ConfigSnapshot;
        use rcode_protocol::SessionMeta;
        use rcode_vault_contract::{Vault, VaultKey, VaultValue};
        use rcode_workspace_trust_contract::{
            WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
            PERMISSION_CONFIG_SHARED_MCP,
        };
        use std::collections::BTreeSet;
        use std::path::{Path, PathBuf};

        struct StubTrustGate {
            state: Mutex<(u64, BTreeSet<String>)>,
        }

        impl StubTrustGate {
            fn new() -> Self {
                Self {
                    state: Mutex::new((
                        5,
                        BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_owned()]),
                    )),
                }
            }

            fn set_grant(&self, granted: bool) {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if granted {
                    guard.1.insert(PERMISSION_CONFIG_SHARED_MCP.to_owned());
                } else {
                    guard.1.remove(PERMISSION_CONFIG_SHARED_MCP);
                }
            }
        }

        impl WorkspaceTrustGate for StubTrustGate {
            fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
                let (generation, permissions) = {
                    let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    (guard.0, guard.1.clone())
                };
                WorkspaceTrustSnapshot {
                    generation,
                    permission_version: 1,
                    permissions,
                    revocation_generations: BTreeMap::new(),
                    revocations_known: true,
                }
            }

            fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
                let snap = self.snapshot(w);
                Box::pin(async move { Ok(snap) })
            }
        }

        struct StubProjectionSource {
            pair: Mutex<(u64, Option<Arc<SourcedConfigRead>>)>,
        }

        impl WorkspaceProjectionSource for StubProjectionSource {
            fn read(&self) -> Option<Arc<SourcedConfigRead>> {
                self.pair.lock().unwrap_or_else(|e| e.into_inner()).1.clone()
            }

            fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
                let guard = self.pair.lock().unwrap_or_else(|e| e.into_inner());
                (guard.0, guard.1.clone())
            }

            fn current_revision(&self) -> u64 {
                self.pair.lock().unwrap_or_else(|e| e.into_inner()).0
            }

            fn changed(&self) -> WorkspaceRevisionFuture<'_> {
                Box::pin(std::future::pending::<u64>())
            }

            fn release_lease(&self) {}
        }

        fn detached_layer() -> Arc<ConfigSnapshot> {
            ConfigSnapshot::detached(serde_json::Map::new(), 7, 70)
        }

        fn sourced_read(
            cwd: &Path,
            layer_snap: &Arc<ConfigSnapshot>,
            trust_generation: u64,
            global_fallback: bool,
        ) -> Arc<SourcedConfigRead> {
            Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                scope: ConfigScope::Workspace {
                    canonical_cwd: cwd.to_path_buf(),
                },
                snapshot: Arc::clone(layer_snap),
                global_layer: None,
                project_shared: Some(layer_snap.clone()),
                project_local: None,
                aggregate_source: Disclosure::Known(SourceFlags::default()),
                field_sources: Vec::new(),
                trust_generation: Some(trust_generation),
                global_fallback,
            }))
        }

        struct GatedVault {
            gets: std::sync::atomic::AtomicUsize,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }

        impl Vault for GatedVault {
            fn get<'a>(
                &'a self,
                _key: &'a VaultKey,
            ) -> rcode_vault_contract::VaultFuture<'a, Option<VaultValue>> {
                let n = self.gets.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if n >= 1 {
                        self.entered.notify_one();
                        self.release.notified().await;
                    }
                    Ok(Some(VaultValue::new(b"vault-secret".to_vec()).expect("nonempty")))
                })
            }

            fn put<'a>(
                &'a self,
                _key: &'a VaultKey,
                _value: VaultValue,
            ) -> rcode_vault_contract::VaultFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }

            fn delete<'a>(
                &'a self,
                _key: &'a VaultKey,
            ) -> rcode_vault_contract::VaultFuture<'a, bool> {
                Box::pin(async { Ok(false) })
            }

            fn get_or_create<'a>(
                &'a self,
                _key: &'a VaultKey,
                candidate: VaultValue,
            ) -> rcode_vault_contract::VaultFuture<'a, VaultValue> {
                Box::pin(async move { Ok(candidate) })
            }
        }

        #[allow(dead_code)]
        struct WsFixture {
            scope: Scope,
            shared: Arc<crate::state::McpShared>,
            discovery: Arc<Discovery>,
            tool_registry: Arc<ToolRegistry>,
            deferred: DeferredToolSet,
            selections: NativeToolSelections,
            owner: ApprovalOwner,
            receipt: ToolHandoffReceipt,
            gate: Arc<StubTrustGate>,
            source: Arc<StubProjectionSource>,
            layer_snap: Arc<ConfigSnapshot>,
            cwd: PathBuf,
            pin: WorkspaceToolPin,
            digest: String,
            server: ScriptedServer,
            conn: Arc<McpConnection>,
            agent: AgentContextState,
            turn: TurnState,
        }

        async fn build_ws_fixture(
            policy: ToolPolicy,
            vault: Option<Arc<dyn Vault>>,
        ) -> WsFixture {
            let server = ScriptedServer::start(vec![echo_tool_definition()]).await;
            let cwd = PathBuf::from(format!(
                "/tmp/rcode-mcp-w08-{}",
                uuid::Uuid::new_v4().simple()
            ));
            let layer_snap = detached_layer();
            let read = sourced_read(&cwd, &layer_snap, 5, false);
            let source = Arc::new(StubProjectionSource {
                pair: Mutex::new((11, Some(read))),
            });
            let subscription = WorkspaceProjectionSubscription::from_source(source.clone());

            let scope = Scope::new_root(serde_json::Map::new());
            let session_id = SessionId("sess-w08".to_owned());
            let agent_id = AgentId("agent-w08".to_owned());
            let turn_id = TurnId("turn-w08".to_owned());
            let agent = AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            };
            let turn = TurnState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: String::new(),
                model: String::new(),
                started_at_ms: 0,
            };
            scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
            scope.set_local(&keys::TURN_STATE, turn.clone());
            scope.set_local(
                &keys::SESSION_META,
                SessionMeta {
                    session_id: session_id.clone(),
                    title: None,
                    directory: Some(cwd.clone()),
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: BTreeMap::new(),
                    extra: serde_json::Map::new(),
                },
            );
            let deferred = DeferredToolSet::new();
            scope.set_local(&keys::TOOL_DEFERRED, deferred.clone());
            let selections = NativeToolSelections::new(session_id.clone());
            scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
            let receipt = ToolHandoffReceipt::new();
            scope.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
            scope.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());

            let gate = Arc::new(StubTrustGate::new());
            let gate_dyn: Arc<dyn WorkspaceTrustGate> = gate.clone();
            scope
                .register_service::<dyn WorkspaceTrustGate>(gate_dyn.clone())
                .expect("register trust gate on scope");
            let broker = Arc::new(ApprovalBroker::new());
            scope
                .register_service::<ApprovalBroker>(Arc::clone(&broker))
                .expect("register approval broker");
            let owner = broker
                .subscribe_session(session_id.clone())
                .expect("subscribe approval session");

            let tool_registry = Arc::new(ToolRegistry::new());
            let bridge_reservation = tool_registry
                .reserve(DYNAMIC_TOOL_BRIDGE_NAME)
                .expect("reserve bridge name");
            tool_registry
                .register_reserved(
                    &bridge_reservation,
                    Arc::new(BridgeStubTool),
                    ToolVisibility::Visible,
                )
                .expect("register bridge");
            let bridge_def = tool_registry
                .get_with_definition(DYNAMIC_TOOL_BRIDGE_NAME)
                .expect("bridge definition")
                .1;
            scope.set_local(
                &keys::TOOL_CACHE_EPOCH,
                ToolCacheEpoch::new(10, tool_registry.generation(), vec![bridge_def])
                    .expect("bridge epoch"),
            );

            let shared = Arc::new(crate::state::McpShared::new(McpConfig::default(), 1));
            shared.set_trust_gate(Some(gate_dyn));
            shared.set_vault(vault.clone());
            shared.register_workspace_cursor(
                &cwd,
                Arc::new(std::sync::Mutex::new(subscription)),
            );

            let auth_cfg = vault.as_ref().map(|_| McpAuthConfig::Bearer {
                vault_name: "proj-vault".to_owned(),
            });
            let server_cfg = McpServerConfig {
                transport: McpServerTransport::StreamableHttp {
                    url: format!("http://127.0.0.1:{}/mcp", server.port),
                    headers: BTreeMap::new(),
                    auth: auth_cfg.clone(),
                },
                tool_policy: policy,
                tool_mode: None,
                timeout_ms: 4_000,
                protocol_version: McpProtocolVersion::V2026_07_28,
                instructions: crate::config::InstructionMode::Disabled,
                custom_instructions: None,
            };
            let pin = WorkspaceToolPin {
                canonical_cwd: cwd.clone(),
                layer: ConfigSourceLayer::ProjectShared,
                pinned_revision: 11,
                pinned_layer: Arc::clone(&layer_snap),
                pinned_trust_generation: 5,
            };
            let digest = "ab".repeat(32);
            shared.apply_workspace_servers(
                &cwd,
                BTreeMap::from([(
                    "ws-proj".to_owned(),
                    WorkspaceServerEntry {
                        local_id: "proj".to_owned(),
                        config: server_cfg,
                        identity_digest: digest.clone(),
                        pin: pin.clone(),
                    },
                )]),
            );
            assert!(shared.apply_workspace_verified_datastore_state(
                &cwd,
                "ws-proj",
                DataStoreRecordState::Enabled(&digest),
                shared.workspace_server_fence_epoch(&cwd, "ws-proj"),
            ));
            assert!(shared.is_workspace_server_enabled(&cwd, "ws-proj"));

            let (generation, conn_epoch, _, _) = shared
                .workspace_server_connect_snapshot(&cwd, "ws-proj")
                .expect("project connect snapshot");
            let attempt_id = shared.next_attempt_id();
            let http_auth = auth_cfg.map(|auth| match auth {
                McpAuthConfig::Bearer { vault_name } => HttpAuth::Bearer { vault_name },
                McpAuthConfig::Header {
                    vault_name,
                    header,
                    prefix,
                } => HttpAuth::Header {
                    vault_name,
                    header,
                    prefix,
                },
            });
            let conn = McpConnection::connect(
                TransportConfig::Http(HttpConfig {
                    url: format!("http://127.0.0.1:{}/mcp", server.port),
                    headers: BTreeMap::new(),
                    auth: http_auth,
                    timeout_ms: 4_000,
                }),
                Revision::R2026,
                generation,
                attempt_id,
                vault,
                crate::transport::CancellationToken::new(),
            )
            .await
            .expect("project HTTP connect");
            assert!(shared.install_workspace_live_connection(
                &cwd,
                "ws-proj",
                generation,
                conn_epoch,
                attempt_id,
                Arc::clone(&conn),
                crate::transport::CancellationToken::new(),
            ));

            let discovery = Discovery::new(
                Arc::clone(&shared),
                deferred.clone(),
                Arc::clone(&tool_registry),
                scope.clone(),
            );
            assert!(discovery
                .discover_workspace_and_publish(
                    &cwd,
                    "ws-proj",
                    &digest,
                    generation,
                    attempt_id,
                    pin.clone(),
                    conn.as_ref(),
                    crate::transport::CancellationToken::new(),
                )
                .await
                .expect("project discovery publish"));

            WsFixture {
                scope,
                shared,
                discovery,
                tool_registry,
                deferred,
                selections,
                owner,
                receipt,
                gate,
                source,
                layer_snap,
                cwd,
                pin,
                digest,
                server,
                conn,
                agent,
                turn,
            }
        }

        impl WsFixture {
            fn selected_ws_echo(&self) -> Arc<dyn Tool> {
                let decl = self
                    .deferred
                    .get_for_scope(&self.scope, "ws-echo")
                    .expect("project declaration visible in scope");
                self.selections
                    .select(&decl, Some("mcp://schemas/w08".to_owned()))
                    .expect("select project tool");
                Arc::clone(decl.tool())
            }

            fn invoke(
                &self,
                scope: Scope,
                tool: Arc<dyn Tool>,
                call_id: &str,
            ) -> tokio::task::JoinHandle<CoreResult<String>> {
                let policy = workspace_policy();
                let call_args = args("hi");
                let presentation = presentation_for(
                    &self.agent.session_id,
                    &self.agent.agent_id,
                    &self.turn.turn_id,
                    call_id,
                    "ws-echo",
                    &call_args,
                );
                let binding = McpInvocationBinding::new(
                    McpInvocationRoute::Bridge,
                    call_id.to_owned(),
                    canonical_map_digest(&call_args),
                    7,
                );
                tokio::spawn(async move {
                    tool.execute_with_route(
                        &scope,
                        &policy,
                        call_args,
                        presentation,
                        Some(binding),
                    )
                    .await
                })
            }

            fn set_projection(&self, revision: u64, read: Option<Arc<SourcedConfigRead>>) {
                *self.source.pair.lock().unwrap_or_else(|e| e.into_inner()) = (revision, read);
            }

            fn restore_live(&self) {
                let read = sourced_read(&self.cwd, &self.layer_snap, 5, false);
                self.set_projection(11, Some(read));
            }

            fn call_count(&self) -> usize {
                self.server.tool_calls().len()
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn w08_project_approval_uses_model_alias_and_wire_uses_raw_name() {
            let fx = build_ws_fixture(ToolPolicy::Ask, None).await;
            let tool = fx.selected_ws_echo();

            let task = fx.invoke(fx.scope.clone(), Arc::clone(&tool), "w08-ask-ok");
            let request = next_approval_request(&fx.owner).await;
            match &request.operation {
                ApprovalOperation::McpTool {
                    server_id,
                    tool_name,
                    reference,
                    ..
                } => {
                    assert_eq!(server_id, "ws-proj");
                    assert_eq!(tool_name, "ws-echo");
                    assert!(reference.starts_with("mcp://tools/"));
                }
                other => panic!("expected McpTool approval, got {other:?}"),
            }
            fx.owner
                .respond(&request.request_id, true, None)
                .expect("approval allow");
            let output = task
                .await
                .expect("call task joined")
                .expect("project bridge call succeeds");
            assert!(!mcp_output_is_error(&output));
            let calls = fx.server.tool_calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "echo", "wire params.name must be raw remote name");

            // allowlist by raw name only must NOT admit the model-facing alias.
            let raw_scope = fx.scope.fork();
            let mut raw_agent = fx.agent.clone();
            raw_agent.allowed_tools = Some(vec!["echo".to_owned()]);
            raw_scope.set_local(&keys::AGENT_CONTEXT, raw_agent);
            let denied = fx
                .invoke(raw_scope, Arc::clone(&tool), "w08-raw-allowlist")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&denied));
            assert_eq!(fx.call_count(), 1);

            fx.conn.close().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn w08_project_post_approval_revoke_rejects_with_zero_wire_frames() {
            let fx = build_ws_fixture(ToolPolicy::Ask, None).await;
            let tool = fx.selected_ws_echo();

            // Projection withdrawal (rev, None) without any config/trust event hint.
            let first = fx.invoke(fx.scope.clone(), Arc::clone(&tool), "w08-post-appr-none");
            let req1 = next_approval_request(&fx.owner).await;
            fx.set_projection(11, None);
            fx.owner
                .respond(&req1.request_id, true, None)
                .expect("respond first");
            let r1 = first.await.expect("first task joined");
            assert!(is_fixed_error(&r1), "post-approval None read must reject: {r1:?}");
            assert_eq!(fx.call_count(), 0);

            // Grant-only revoke (permission removed, generation unchanged, no event hint)
            // after the second call has passed admission and is waiting in approval.
            fx.restore_live();
            fx.gate.set_grant(true);
            let second = fx.invoke(fx.scope.clone(), Arc::clone(&tool), "w08-post-appr-grant");
            let req2 = next_approval_request(&fx.owner).await;
            fx.gate.set_grant(false);
            fx.owner
                .respond(&req2.request_id, true, None)
                .expect("respond second");
            let r2 = second.await.expect("second task joined");
            assert!(is_fixed_error(&r2), "post-approval grant revoke must reject: {r2:?}");
            assert_eq!(fx.call_count(), 0);

            fx.conn.close().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn w08_project_dropped_hint_matrix_and_global_alias_priority() {
            let fx = build_ws_fixture(ToolPolicy::Allow, None).await;
            let tool = fx.selected_ws_echo();

            // Positive baseline proves server reachability and counts one real frame.
            let ok = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-base")
                .await
                .expect("baseline task joined");
            assert!(ok.is_ok(), "baseline call succeeds: {ok:?}");
            assert_eq!(fx.call_count(), 1);
            assert_eq!(fx.server.tool_calls()[0].0, "echo");
            let before_version = fx
                .deferred
                .get_for_scope(&fx.scope, "ws-echo")
                .expect("project visible")
                .version();

            // 1. Same revision, but projection now reports global fallback.
            let fallback_read = sourced_read(&fx.cwd, &fx.layer_snap, 5, true);
            fx.set_projection(11, Some(fallback_read));
            let r = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-fallback")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);

            // 2. Terminal release `(rev, None)` with no subscription hint consumed.
            fx.set_projection(12, None);
            let r = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-none")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);

            // 3. Replacement layer Arc (same content, different pointer identity).
            fx.restore_live();
            let other_layer = detached_layer();
            let swapped = sourced_read(&fx.cwd, &other_layer, 5, false);
            fx.set_projection(11, Some(swapped));
            let r = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-arc-swap")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);

            // 4. Standalone .mcp permission revocation without generation bump.
            fx.restore_live();
            fx.gate.set_grant(false);
            let r = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-grant-drop")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);
            fx.gate.set_grant(true);

            // 5. Cross-workspace caller SESSION_META cannot call workspace A's McpTool.
            let other_scope = fx.scope.fork();
            let mut other_meta: SessionMeta = other_scope
                .get_inherited(&keys::SESSION_META)
                .ok()
                .flatten()
                .expect("session meta");
            other_meta.directory = Some(PathBuf::from("/tmp/rcode-mcp-w08-other-ws"));
            other_scope.set_local(&keys::SESSION_META, other_meta);
            let r = fx
                .invoke(other_scope, Arc::clone(&tool), "w08-cross-ws")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);

            // 6. Late global tool `ws-echo` wins `get_for_scope` and blocks project handle.
            fx.discovery.seed_test_publication(
                "global-mcp",
                &[("ws-echo", "Global echo")],
                crate::discovery::OmissionCounts::default(),
            );
            let resolved = fx
                .deferred
                .get_for_scope(&fx.scope, "ws-echo")
                .expect("global alias visible in scope");
            assert_ne!(resolved.version(), before_version);
            let r = fx
                .invoke(fx.scope.clone(), Arc::clone(&tool), "w08-global-precedence")
                .await
                .expect("task joined");
            assert!(is_fixed_error(&r));
            assert_eq!(fx.call_count(), 1);

            fx.conn.close().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn w08_project_post_vault_revoke_pre_handoff_zero_frames() {
            let vault = Arc::new(GatedVault {
                gets: std::sync::atomic::AtomicUsize::new(0),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let vault_dyn: std::sync::Arc<dyn Vault> = vault.clone();
            let fx = build_ws_fixture(ToolPolicy::Allow, Some(vault_dyn)).await;
            assert_eq!(vault.gets.load(Ordering::SeqCst), 1);

            let tool = fx.selected_ws_echo();
            let task = fx.invoke(fx.scope.clone(), tool, "w08-post-vault");
            tokio::time::timeout(Duration::from_secs(5), vault.entered.notified())
                .await
                .expect("pre-handoff vault read entered");
            assert_eq!(fx.call_count(), 0, "still before handoff");

            // Hint-free withdrawal while suspended in the Vault await.
            fx.set_projection(11, None);
            vault.release.notify_one();
            let result = tokio::time::timeout(Duration::from_secs(5), async move {
                task.await
            })
            .await
            .expect("task completes within timeout")
            .expect("task joined");
            assert!(is_fixed_error(&result), "pre-handoff revoke must FixedError: {result:?}");
            assert_eq!(fx.call_count(), 0, "zero tools/call frames sent");
            assert!(fx.receipt.outcome("w08-post-vault").is_none());

            fx.conn.close().await;
        }
    }
}
