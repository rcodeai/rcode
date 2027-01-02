//! Selected-only deferred native/bridge admission and executor route bindings.
//!
//! Spec: TOOL-API-03, TOOL-ACC-19, TOOL-ACC-20, PROTO-API-04, MCP-API-05

use rcode_core::Scope;
use rcode_protocol::{
    DeferredToolMode, DeferredToolPresentationPolicy, DeferredToolSnapshot, McpInvocationBinding,
    McpInvocationRoute, NativeToolSelectionSnapshot, ProjectedNativeToolSet, Tool, ToolCacheEpoch,
    ToolDefinition, ToolOverlay, ToolRegistry, DYNAMIC_TOOL_BRIDGE_NAME,
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_ROUTE_BINDING_STAMP: AtomicU64 = AtomicU64::new(1);

/// Live effective deferred presentation mode; absent policy defaults to `Auto`.
///
/// Spec: TOOL-API-03, PROTO-API-04
pub(crate) fn policy_mode(scope: &Scope, name: &str) -> DeferredToolMode {
    scope
        .service::<dyn DeferredToolPresentationPolicy>()
        .map_or(DeferredToolMode::Auto, |policy| policy.tool_mode_for_scope(scope, name))
}

fn canonical_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&str, &Value> =
                map.iter().map(|(key, value)| (key.as_str(), value)).collect();
            let mut out = Map::new();
            for (key, value) in sorted {
                out.insert(key.to_string(), canonical_value(value));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_value).collect()),
        other => other.clone(),
    }
}

/// SHA-256 over canonical sorted-key UTF-8 JSON of final normalized target arguments.
///
/// Spec: TOOL-API-03, PROTO-API-04
pub(crate) fn canonical_arguments_digest(arguments: &Map<String, Value>) -> [u8; 32] {
    let canonical = canonical_value(&Value::Object(arguments.clone()));
    let bytes = serde_json::to_vec(&canonical).expect("JSON object serialization cannot fail");
    Sha256::digest(bytes).into()
}

/// Mints a fresh call-unique binding AFTER final normalization and post-hook rechecks.
///
/// Spec: TOOL-API-03, TOOL-ACC-19, PROTO-API-04
pub(crate) fn mint_route_binding(
    route: McpInvocationRoute,
    call_id: &str,
    arguments: &Map<String, Value>,
) -> McpInvocationBinding {
    let stamp = loop {
        let candidate = NEXT_ROUTE_BINDING_STAMP.fetch_add(1, Ordering::Relaxed);
        if candidate != 0 {
            break candidate;
        }
    };
    McpInvocationBinding::new(
        route,
        call_id.to_string(),
        canonical_arguments_digest(arguments),
        stamp,
    )
}

fn epoch_allows_native(epoch: Option<&ToolCacheEpoch>, name: &str, definition: &ToolDefinition, projected: &ProjectedNativeToolSet) -> bool {
    match epoch {
        Some(epoch) if epoch.contains_name(name) => epoch
            .definitions()
            .iter()
            .find(|entry| entry.name == name)
            .is_some_and(|entry| entry == definition),
        _ => projected.get(name).is_some_and(|entry| entry.definition() == definition),
    }
}

/// Exclusive selected-only native resolution for ordinary direct named deferred calls.
///
/// Spec: TOOL-API-03, TOOL-ACC-19, TOOL-ACC-20, PROTO-API-04
pub(crate) fn resolve_direct_native(
    scope: &Scope,
    registry: &ToolRegistry,
    deferred: &DeferredToolSnapshot,
    selections: &NativeToolSelectionSnapshot,
    projected: &ProjectedNativeToolSet,
    epoch: Option<&ToolCacheEpoch>,
    overlay: &ToolOverlay,
    allowlist: Option<&[String]>,
    name: &str,
) -> Option<(Arc<dyn Tool>, ToolDefinition, u64)> {
    if policy_mode(scope, name).effective(projected.native_append_supported())
        == DeferredToolMode::Dynamic
    {
        return None;
    }
    let (tool, definition) = projected.resolve_projected_tool(
        registry, deferred, selections, name, overlay, allowlist,
    )?;
    if !epoch_allows_native(epoch, name, &definition, projected) {
        return None;
    }
    let version = selections.get(name)?.version();
    Some((tool, definition, version))
}

/// Complete class-B bridge availability predicate (bridge itself + target ceiling checks).
///
/// Spec: TOOL-API-03, TOOL-ACC-19, TOOL-ACC-20, PROTO-API-04
pub(crate) fn bridge_available(
    scope: &Scope,
    registry: &ToolRegistry,
    bound_bridge: &Arc<dyn Tool>,
    enable_dynamic_tool: bool,
    overlay: &ToolOverlay,
    allowlist: Option<&[String]>,
    epoch: Option<&ToolCacheEpoch>,
    target_name: &str,
) -> bool {
    if !enable_dynamic_tool || target_name == DYNAMIC_TOOL_BRIDGE_NAME {
        return false;
    }
    if !registry.public_names().iter().any(|name| name == DYNAMIC_TOOL_BRIDGE_NAME) {
        return false;
    }
    if epoch.is_some_and(|epoch| !epoch.contains_name(DYNAMIC_TOOL_BRIDGE_NAME)) {
        return false;
    }
    let Some((bridge, _)) = registry.resolve_effective_tool(
        scope,
        allowlist,
        overlay,
        DYNAMIC_TOOL_BRIDGE_NAME,
    ) else {
        return false;
    };
    if !Arc::ptr_eq(&bridge, bound_bridge) {
        return false;
    }
    if overlay.is_hidden(target_name)
        || allowlist.is_some_and(|allowed| !allowed.iter().any(|name| name == target_name))
        || registry.is_reserved(target_name)
        || registry.is_registered(target_name)
    {
        return false;
    }
    true
}

/// Selected-deferred class-B bridge target resolution under all live route guards.
///
/// Spec: TOOL-API-03, TOOL-ACC-19, TOOL-ACC-20, PROTO-API-04
pub(crate) fn resolve_bridge_target(
    scope: &Scope,
    registry: &ToolRegistry,
    bound_bridge: &Arc<dyn Tool>,
    enable_dynamic_tool: bool,
    disable_dynamic_tool_when_native_available: bool,
    deferred: &DeferredToolSnapshot,
    selections: &NativeToolSelectionSnapshot,
    projected: Option<&ProjectedNativeToolSet>,
    epoch: Option<&ToolCacheEpoch>,
    overlay: &ToolOverlay,
    allowlist: Option<&[String]>,
    target_name: &str,
) -> Option<(Arc<dyn Tool>, ToolDefinition, u64)> {
    let native_supported = projected.is_some_and(ProjectedNativeToolSet::native_append_supported);
    let blocked_by_native = disable_dynamic_tool_when_native_available
        && (epoch.is_some_and(|epoch| epoch.contains_name(target_name))
            || projected.is_some_and(|projected| projected.get(target_name).is_some()));
    if policy_mode(scope, target_name).effective(native_supported) == DeferredToolMode::Native
        || blocked_by_native
        || !bridge_available(
            scope,
            registry,
            bound_bridge,
            enable_dynamic_tool,
            overlay,
            allowlist,
            epoch,
            target_name,
        )
    {
        return None;
    }
    let (tool, definition) = selections.resolve_selected_tool(
        registry, deferred, target_name, overlay, allowlist,
    )?;
    let version = selections.get(target_name)?.version();
    Some((tool, definition, version))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rcode_core::{ConfigDocument, CoreResult};
    use rcode_protocol::{
        DeferredToolDeclaration, DeferredToolSet, NativeToolSelections, ParameterSpec, ParamType,
        SessionId, WorkspacePolicy,
    };
    use serde_json::json;

    struct StubTool(&'static str);

    #[async_trait]
    impl Tool for StubTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: self.0.to_string(),
                description: "deferred stub".to_string(),
                parameters: vec![ParameterSpec {
                    name: "value".to_string(),
                    description: "value".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(json!("default")),
                }],
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _policy: &WorkspacePolicy,
            _args: Map<String, Value>,
        ) -> CoreResult<String> {
            Ok("ok".to_string())
        }
    }

    struct StubPolicy(DeferredToolMode);

    impl DeferredToolPresentationPolicy for StubPolicy {
        fn tool_mode(&self, _name: &str) -> DeferredToolMode {
            self.0
        }
        fn always_show_schema(&self) -> bool {
            false
        }
    }

    #[test]
    fn canonical_digest_sorts_nested_keys_and_ignores_order() {
        let mut a = Map::new();
        a.insert("z".to_string(), json!(1));
        a.insert("a".to_string(), json!({"y": 2, "b": [ {"k": 1, "c": 0} ]}));
        let mut b = Map::new();
        b.insert("a".to_string(), json!({"b": [{"c": 0, "k": 1}], "y": 2}));
        b.insert("z".to_string(), json!(1));
        assert_eq!(canonical_arguments_digest(&a), canonical_arguments_digest(&b));
        a.insert("z".to_string(), json!(2));
        assert_ne!(canonical_arguments_digest(&a), canonical_arguments_digest(&b));
    }

    #[test]
    fn bindings_are_call_unique_and_route_bound() {
        let args = Map::new();
        let first = mint_route_binding(McpInvocationRoute::Native, "c1", &args);
        let second = mint_route_binding(McpInvocationRoute::Bridge, "c2", &args);
        assert_ne!(first.stamp(), second.stamp());
        assert_eq!(first.route(), McpInvocationRoute::Native);
        assert_eq!(second.route(), McpInvocationRoute::Bridge);
        assert_eq!(first.call_id(), "c1");
        assert_eq!(first.arguments_digest(), &canonical_arguments_digest(&args));
    }

    fn fixture() -> (Scope, Arc<ToolRegistry>, Arc<dyn Tool>, DeferredToolSet, NativeToolSelections, ToolOverlay) {
        let root = Scope::new_root(ConfigDocument::new());
        root.register_service::<dyn DeferredToolPresentationPolicy>(Arc::new(StubPolicy(DeferredToolMode::Auto))).unwrap();
        let bridge: Arc<dyn Tool> = Arc::new(StubTool(DYNAMIC_TOOL_BRIDGE_NAME));
        let registry = Arc::new(ToolRegistry::new());
        registry.register(Arc::clone(&bridge)).unwrap();
        let deferred = DeferredToolSet::new();
        let owner = deferred.create_owner();
        let tool: Arc<dyn Tool> = Arc::new(StubTool("deferred_x"));
        let decl = DeferredToolDeclaration::new(tool, StubTool("deferred_x").definition()).unwrap();
        deferred.replace_owner(&registry, &owner, vec![decl]).unwrap();
        let selections = NativeToolSelections::new(SessionId("s1".to_string()));
        selections.select(&deferred.get("deferred_x").unwrap(), Some("mcp://schemas/r".to_string())).unwrap();
        (root, registry, bridge, deferred, selections, ToolOverlay::default())
    }

    #[test]
    fn direct_native_requires_p_and_epoch_or_append_membership_and_bridge_guards_mode() {
        let (root, registry, bridge, deferred, selections, overlay) = fixture();
        let ds = deferred.snapshot();
        let ss = selections.snapshot();
        let empty_p = ProjectedNativeToolSet::new(vec![]).unwrap();
        assert!(resolve_direct_native(&root, &registry, &ds, &ss, &empty_p, None, &overlay, None, "deferred_x").is_none());

        let p = ProjectedNativeToolSet::new(vec![ss.get("deferred_x").unwrap().clone()]).unwrap();
        // No epoch: P membership admits append-projected selection.
        assert!(resolve_direct_native(&root, &registry, &ds, &ss, &p, None, &overlay, None, "deferred_x").is_some());

        let epoch = ToolCacheEpoch::new(1, registry.generation(), vec![StubTool("other").definition()]).unwrap();
        assert!(resolve_direct_native(&root, &registry, &ds, &ss, &p, Some(&epoch), &overlay, None, "deferred_x").is_some());

        // P-projected target cannot go through bridge when disable_dynamic_tool_when_native_available=true.
        assert!(resolve_bridge_target(&root, &registry, &bridge, true, true, &ds, &ss, Some(&p), None, &overlay, None, "deferred_x").is_none());
        // When disable_dynamic_tool_when_native_available=false, P-projected target may still use bridge in Auto mode.
        assert!(resolve_bridge_target(&root, &registry, &bridge, true, false, &ds, &ss, Some(&p), None, &overlay, None, "deferred_x").is_some());
        assert!(resolve_bridge_target(&root, &registry, &bridge, true, true, &ds, &ss, None, None, &overlay, None, "deferred_x").is_some());
        // Bridge requires epoch membership for the bridge itself when epoch is bound.
        let bridge_epoch = ToolCacheEpoch::new(2, registry.generation(), vec![StubTool("other").definition()]).unwrap();
        assert!(resolve_bridge_target(&root, &registry, &bridge, true, true, &ds, &ss, None, Some(&bridge_epoch), &overlay, None, "deferred_x").is_none());
    }

    #[test]
    fn native_if_support_blocks_bridge_only_when_native_append_is_supported() {
        let (_, registry, bridge, deferred, selections, overlay) = fixture();
        let root = Scope::new_root(ConfigDocument::new());
        root.register_service::<dyn DeferredToolPresentationPolicy>(Arc::new(StubPolicy(
            DeferredToolMode::NativeIfSupport,
        )))
        .unwrap();
        let ds = deferred.snapshot();
        let ss = selections.snapshot();

        // Unsupported candidate: NativeIfSupport behaves like Dynamic -> bridge allowed, direct native blocked.
        let unsupported_p = ProjectedNativeToolSet::with_native_append_supported(vec![], false).unwrap();
        assert!(resolve_direct_native(
            &root, &registry, &ds, &ss, &unsupported_p, None, &overlay, None, "deferred_x"
        ).is_none());
        assert!(resolve_bridge_target(
            &root, &registry, &bridge, true, true, &ds, &ss, Some(&unsupported_p), None, &overlay, None, "deferred_x"
        ).is_some());

        // Supported candidate: NativeIfSupport behaves like Native -> bridge blocked even when
        // disable_dynamic_tool_when_native_available=false and P is empty; direct native allowed when in P.
        let supported_empty_p = ProjectedNativeToolSet::with_native_append_supported(vec![], true).unwrap();
        assert!(resolve_bridge_target(
            &root, &registry, &bridge, true, false, &ds, &ss, Some(&supported_empty_p), None, &overlay, None, "deferred_x"
        ).is_none());
        let supported_p = ProjectedNativeToolSet::with_native_append_supported(
            vec![ss.get("deferred_x").unwrap().clone()],
            true,
        )
        .unwrap();
        assert!(resolve_direct_native(
            &root, &registry, &ds, &ss, &supported_p, None, &overlay, None, "deferred_x"
        ).is_some());
    }
}
