//! `PROTO-ACC-04..06`: `ToolRegistry` duplicate rejection, lookup, deterministic listing,
//! allowlist filtering, reservation ownership, and atomic visibility transitions
//! (`PROTO-API-04`, `PROTO-INV-03`).
//!
//! CTR-INV-07: every test owns its own registry and tool instances.

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, ModelSpec, OverlayAllowlistMode, ParamType, ParameterSpec, Tool, ToolCacheEpoch,
    ToolDefinition, ToolOverlay, ToolRegistry, ToolReservation, ToolVisibility, WorkspacePolicy,
    DYNAMIC_TOOL_BRIDGE_NAME,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, RwLock};
use std::thread;

struct StubTool {
    name: &'static str,
    description: &'static str,
}

#[async_trait]
impl Tool for StubTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: self.description.to_string(),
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
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!("{}:{}", self.name, args.len()))
    }
}

fn tool(name: &'static str, description: &'static str) -> Arc<dyn Tool> {
    Arc::new(StubTool { name, description })
}

fn assert_external<T: std::fmt::Debug>(result: CoreResult<T>) {
    match result {
        Err(CoreError::External { .. }) => {}
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn definition_names(registry: &ToolRegistry) -> Vec<String> {
    registry
        .definitions(None)
        .into_iter()
        .map(|definition| definition.name)
        .collect()
}

fn assert_get_map(registry: &ToolRegistry, names: &[&str], visible: &[bool]) {
    for (name, visible) in names.iter().zip(visible.iter()) {
        assert_eq!(
            registry.get(*name).is_some(),
            *visible,
            "get({name}) visibility"
        );
    }
}

fn assert_visibility_map(registry: &ToolRegistry, expected: &[(&str, bool)]) {
    let mut expected = expected.to_vec();
    expected.sort_unstable_by(|(left, _), (right, _)| (*left).cmp(*right));
    for (name, visible) in &expected {
        assert_eq!(
            registry.get(*name).is_some(),
            *visible,
            "get({name}) visibility"
        );
        assert!(registry.is_registered(*name), "is_registered({name})");
        assert!(registry.is_reserved(*name), "is_reserved({name})");
    }
    let visible_names: Vec<String> = expected
        .iter()
        .filter(|(_, visible)| *visible)
        .map(|(name, _)| (*name).to_string())
        .collect();
    assert_eq!(registry.list(), visible_names);
    assert_eq!(definition_names(registry), visible_names);
}

fn apply_visibility(
    registry: &ToolRegistry,
    reservations: &[ToolReservation],
    visible: &[bool],
) {
    let updates: Vec<(&ToolReservation, ToolVisibility)> = reservations
        .iter()
        .zip(visible.iter())
        .map(|(reservation, is_visible)| {
            let visibility = if *is_visible {
                ToolVisibility::Visible
            } else {
                ToolVisibility::Hidden
            };
            (reservation, visibility)
        })
        .collect();
    registry
        .set_visibility_batch(&updates)
        .expect("valid visibility batch must commit");
}

fn wait_for(flag: &AtomicBool) -> bool {
    for iteration in 0..5_000_000 {
        if flag.load(Ordering::Acquire) {
            return true;
        }
        if iteration % 64 == 0 {
            std::thread::yield_now();
        } else {
            std::hint::spin_loop();
        }
    }
    false
}

#[test]
fn registration_lookup_and_listing_are_deterministic() {
    let registry = ToolRegistry::new();
    assert!(registry.list().is_empty());
    assert!(registry.get("read_file").is_none());

    registry.register(tool("write_file", "writes")).expect("first register");
    registry.register(tool("read_file", "reads")).expect("second register");
    registry
        .register(tool("execute_command", "runs"))
        .expect("third register");

    assert_eq!(
        registry.list(),
        vec![
            "execute_command".to_string(),
            "read_file".to_string(),
            "write_file".to_string()
        ]
    );
    assert_eq!(
        registry.get("read_file").expect("registered").definition().description,
        "reads"
    );
}

#[test]
fn duplicate_names_are_rejected_without_overwriting() {
    let registry = ToolRegistry::new();
    registry
        .register(tool("read_file", "original"))
        .expect("first register");

    let duplicate = registry.register(tool("read_file", "replacement"));
    assert!(
        matches!(duplicate, Err(CoreError::External { .. })),
        "duplicate tool registration must fail with CoreError::External, got {duplicate:?}"
    );

    assert_eq!(
        registry.get("read_file").expect("original retained").definition().description,
        "original",
        "rejected duplicate must not overwrite the registered tool"
    );
    assert_eq!(registry.list(), vec!["read_file".to_string()]);
}

#[test]
fn definitions_support_allowlist_filtering() {
    let registry = ToolRegistry::new();
    registry.register(tool("write_file", "writes")).expect("register");
    registry.register(tool("read_file", "reads")).expect("register");
    registry
        .register(tool("execute_command", "runs"))
        .expect("register");

    let all: Vec<String> = registry
        .definitions(None)
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    assert_eq!(
        all,
        vec![
            "execute_command".to_string(),
            "read_file".to_string(),
            "write_file".to_string()
        ]
    );

    let allowlist = vec!["write_file".to_string(), "read_file".to_string()];
    let narrowed: Vec<String> = registry
        .definitions(Some(&allowlist))
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    assert_eq!(
        narrowed,
        vec!["read_file".to_string(), "write_file".to_string()]
    );

    let unknown_only = vec!["missing_tool".to_string()];
    assert!(registry.definitions(Some(&unknown_only)).is_empty());

    let empty: Vec<String> = Vec::new();
    assert!(
        registry.definitions(Some(&empty)).is_empty(),
        "an empty allowlist must deny every tool"
    );
}

#[test]
fn reservations_claim_names_without_becoming_callable() {
    let registry = ToolRegistry::new();
    let reservation = registry.reserve("read_file").expect("reserve read_file");

    assert!(registry.is_reserved("read_file"));
    assert!(!registry.is_registered("read_file"));
    assert!(registry.get("read_file").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());

    assert_external(registry.reserve("read_file"));
    assert_external(registry.register(tool("read_file", "colliding")));
    assert!(registry.get("read_file").is_none());
    assert!(registry.is_reserved("read_file"));

    drop(reservation);
    assert!(
        registry.is_reserved("read_file"),
        "dropping a handle must never release the reservation"
    );
    assert_external(registry.reserve("read_file"));
}

#[test]
fn reserve_rejects_registered_names() {
    let registry = ToolRegistry::new();
    registry
        .register(tool("write_file", "writes"))
        .expect("register");

    assert_external(registry.reserve("write_file"));
    assert!(!registry.is_reserved("write_file"));

    assert_eq!(
        registry.get("write_file").expect("registered").definition().description,
        "writes",
        "a rejected reservation must not replace the registered tool"
    );
}

#[test]
fn register_reserved_requires_owning_registry_and_matching_name() {
    let registry = ToolRegistry::new();
    let other = ToolRegistry::new();
    let reservation = registry.reserve("name-sentinel").expect("reserve name");
    let foreign = other
        .reserve("foreign-name-sentinel")
        .expect("foreign reservation");

    assert_external_value_free(
        registry.register_reserved(
            &foreign,
            tool("foreign-name-sentinel", "foreign"),
            ToolVisibility::Visible,
        ),
        &["foreign-name-sentinel"],
    );
    assert!(!registry.is_registered("name-sentinel"));
    assert!(registry.get("name-sentinel").is_none());

    assert_external_value_free(
        registry.register_reserved(
            &reservation,
            tool("definition-name-sentinel", "wrong name"),
            ToolVisibility::Visible,
        ),
        &["name-sentinel", "definition-name-sentinel"],
    );
    assert!(!registry.is_registered("name-sentinel"));
    assert!(!registry.is_registered("definition-name-sentinel"));
    assert!(registry.list().is_empty());

    registry
        .register_reserved(
            &reservation,
            tool("name-sentinel", "reads"),
            ToolVisibility::Visible,
        )
        .expect("bind matching reserved tool");
    assert!(registry.is_registered("name-sentinel"));
    assert_eq!(
        registry.get("name-sentinel").expect("visible").definition().description,
        "reads"
    );

    assert_external(registry.register_reserved(
        &reservation,
        tool("name-sentinel", "replacement"),
        ToolVisibility::Hidden,
    ));
    assert_eq!(
        registry
            .get("name-sentinel")
            .expect("original retained")
            .definition()
            .description,
        "reads",
        "a second callable registration must be rejected without overwriting"
    );
}

#[test]
fn hidden_registrations_stay_registered_but_invisible() {
    let registry = ToolRegistry::new();
    let hidden = registry.reserve("execute_command").expect("reserve hidden");
    registry
        .register_reserved(
            &hidden,
            tool("execute_command", "runs"),
            ToolVisibility::Hidden,
        )
        .expect("bind hidden initial state");

    let visible = registry.reserve("read_file").expect("reserve visible");
    registry
        .register_reserved(
            &visible,
            tool("read_file", "reads"),
            ToolVisibility::Visible,
        )
        .expect("bind visible initial state");

    assert!(registry.is_reserved("execute_command"));
    assert!(registry.is_registered("execute_command"));
    assert!(registry.get("execute_command").is_none());
    assert_external(registry.reserve("execute_command"));
    assert_external(registry.register(tool("execute_command", "collision")));
    assert_eq!(registry.list(), vec!["read_file".to_string()]);
    assert_eq!(definition_names(&registry), vec!["read_file".to_string()]);

    registry
        .set_visibility(&hidden, ToolVisibility::Visible)
        .expect("reveal hidden registration");
    assert_eq!(
        registry.get("execute_command").expect("revealed").definition().description,
        "runs"
    );
    assert_eq!(
        registry.list(),
        vec!["execute_command".to_string(), "read_file".to_string()]
    );

    registry
        .set_visibility(&visible, ToolVisibility::Hidden)
        .expect("hide visible registration");
    assert!(registry.get("read_file").is_none());
    assert!(registry.is_registered("read_file"));
    assert_eq!(registry.list(), vec!["execute_command".to_string()]);
    assert_eq!(
        definition_names(&registry),
        vec!["execute_command".to_string()]
    );
}

#[test]
fn resolved_handles_survive_hiding() {
    let registry = ToolRegistry::new();
    let reservation = registry.reserve("read_file").expect("reserve read_file");
    registry
        .register_reserved(
            &reservation,
            tool("read_file", "reads"),
            ToolVisibility::Visible,
        )
        .expect("bind visible");

    let resolved = registry.get("read_file").expect("visible before hiding");
    registry
        .set_visibility(&reservation, ToolVisibility::Hidden)
        .expect("hide");

    assert!(registry.get("read_file").is_none());
    assert_eq!(resolved.definition().name, "read_file");
    assert_eq!(
        resolved.definition().description,
        "reads",
        "a handle obtained before hiding must remain usable"
    );
}

#[test]
fn set_visibility_requires_owner_and_callable_registration() {
    let registry = ToolRegistry::new();
    let other = ToolRegistry::new();

    let reservation_only = registry
        .reserve("name-sentinel")
        .expect("reserve reservation-only");
    assert_external_value_free(
        registry.set_visibility(&reservation_only, ToolVisibility::Visible),
        &["name-sentinel"],
    );

    let write = registry.reserve("write_file").expect("reserve write_file");
    registry
        .register_reserved(
            &write,
            tool("write_file", "writes"),
            ToolVisibility::Visible,
        )
        .expect("bind write_file");

    let foreign_write = other
        .reserve("foreign-name-sentinel")
        .expect("foreign reservation");
    assert_external_value_free(
        registry.set_visibility(&foreign_write, ToolVisibility::Hidden),
        &["foreign-name-sentinel"],
    );
    assert!(
        registry.get("write_file").is_some(),
        "a foreign reservation must not change visibility"
    );

    let foreign_read = other.reserve("read_file").expect("foreign reserve read_file");
    assert_external(registry.set_visibility(&foreign_read, ToolVisibility::Visible));
    assert!(registry.get("read_file").is_none());
}

#[test]
fn batch_visibility_validates_every_entry_before_committing() {
    let registry = ToolRegistry::new();
    let other = ToolRegistry::new();

    let alpha = registry.reserve("alpha").expect("reserve alpha");
    let beta = registry.reserve("beta").expect("reserve beta");
    let gamma = registry.reserve("gamma").expect("reserve gamma");
    let unbound = registry.reserve("unbound").expect("reserve unbound");
    registry
        .register_reserved(&alpha, tool("alpha", "a"), ToolVisibility::Visible)
        .expect("bind alpha");
    registry
        .register_reserved(&beta, tool("beta", "b"), ToolVisibility::Hidden)
        .expect("bind beta");
    registry
        .register_reserved(&gamma, tool("gamma", "g"), ToolVisibility::Visible)
        .expect("bind gamma");

    let foreign = other.reserve("alpha").expect("foreign reserve alpha");
    let initial = [("alpha", true), ("beta", false), ("gamma", true)];

    assert!(registry.is_reserved("unbound"));
    assert!(!registry.is_registered("unbound"));
    assert!(registry.get("unbound").is_none());

    assert_external(registry.set_visibility_batch(&[
        (&alpha, ToolVisibility::Hidden),
        (&unbound, ToolVisibility::Visible),
    ]));
    assert_visibility_map(&registry, &initial);

    assert_external(registry.set_visibility_batch(&[
        (&alpha, ToolVisibility::Hidden),
        (&foreign, ToolVisibility::Visible),
    ]));
    assert_visibility_map(&registry, &initial);

    let alpha_clone = alpha.clone();
    assert_external(registry.set_visibility_batch(&[
        (&alpha, ToolVisibility::Hidden),
        (&alpha_clone, ToolVisibility::Visible),
    ]));
    assert_visibility_map(&registry, &initial);

    let empty_batch: &[(&ToolReservation, ToolVisibility)] = &[];
    registry
        .set_visibility_batch(empty_batch)
        .expect("empty batch is a no-op");
    assert_visibility_map(&registry, &initial);

    registry
        .set_visibility_batch(&[
            (&alpha, ToolVisibility::Hidden),
            (&beta, ToolVisibility::Visible),
        ])
        .expect("valid batch commits");
    assert_visibility_map(&registry, &[("alpha", false), ("beta", true), ("gamma", true)]);
}

#[test]
fn concurrent_readers_never_observe_a_partial_group_transition() {
    const NAMES: [&str; 4] = ["alpha", "beta", "gamma", "theta"];
    const OLD_VISIBLE: [bool; 4] = [true, true, false, false];
    const NEW_VISIBLE: [bool; 4] = [false, true, true, false];
    const READERS: usize = 4;

    let registry = Arc::new(ToolRegistry::new());
    let mut reservations = Vec::new();
    for (index, name) in NAMES.iter().enumerate() {
        let reservation = registry.reserve(*name).expect("reserve");
        let visibility = if OLD_VISIBLE[index] {
            ToolVisibility::Visible
        } else {
            ToolVisibility::Hidden
        };
        registry
            .register_reserved(&reservation, tool(*name, "concurrent"), visibility)
            .expect("bind reserved tool");
        reservations.push(reservation);
    }

    let visible_names = |visible: &[bool; 4]| -> Arc<Vec<String>> {
        Arc::new(
            NAMES
                .iter()
                .zip(visible)
                .filter(|(_, is_visible)| **is_visible)
                .map(|(name, _)| (*name).to_string())
                .collect(),
        )
    };
    let old_names = visible_names(&OLD_VISIBLE);
    let new_names = visible_names(&NEW_VISIBLE);

    let resolved_before = registry.get("beta").expect("beta initially visible");
    let hidden_after = registry.get("alpha").expect("alpha initially visible");

    let old_seen = Arc::new(AtomicBool::new(false));
    let new_seen = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let start = Arc::new(Barrier::new(READERS + 1));

    let mut readers = Vec::new();
    for _ in 0..READERS {
        let registry = Arc::clone(&registry);
        let old_names = Arc::clone(&old_names);
        let new_names = Arc::clone(&new_names);
        let old_seen = Arc::clone(&old_seen);
        let new_seen = Arc::clone(&new_seen);
        let stop = Arc::clone(&stop);
        let start = Arc::clone(&start);
        readers.push(thread::spawn(move || {
            start.wait();
            while !stop.load(Ordering::Acquire) {
                let listed: Vec<String> = registry
                    .list()
                    .into_iter()
                    .filter(|name| NAMES.contains(&name.as_str()))
                    .collect();
                assert!(
                    listed == *old_names || listed == *new_names,
                    "list observed a partial group transition: {listed:?}"
                );
                if listed == *old_names {
                    old_seen.store(true, Ordering::Release);
                }
                if listed == *new_names {
                    new_seen.store(true, Ordering::Release);
                }

                let defined: Vec<String> = registry
                    .definitions(None)
                    .into_iter()
                    .map(|definition| definition.name)
                    .filter(|name| NAMES.contains(&name.as_str()))
                    .collect();
                assert!(
                    defined == *old_names || defined == *new_names,
                    "definitions observed a partial group transition: {defined:?}"
                );

                for name in NAMES {
                    assert!(
                        registry.is_registered(name),
                        "visibility batches must never unregister {name}"
                    );
                }
                // Names whose visibility is identical in both maps keep a fixed result;
                // toggled names may legitimately resolve to either old or new here. Exact
                // toggled-name get assertions are made at the post-commit gates below.
                assert!(
                    registry.get("beta").is_some(),
                    "always-visible tool must stay visible"
                );
                assert!(
                    registry.get("theta").is_none(),
                    "always-hidden tool must stay hidden"
                );

                // Leave scheduling opportunities for the committing writer; no sleeps.
                std::thread::yield_now();
            }
        }));
    }

    start.wait();
    assert_get_map(&registry, &NAMES, &OLD_VISIBLE);

    apply_visibility(&registry, &reservations, &NEW_VISIBLE);
    let observed_new = wait_for(&new_seen);
    assert_get_map(&registry, &NAMES, &NEW_VISIBLE);

    old_seen.store(false, Ordering::Release);
    apply_visibility(&registry, &reservations, &OLD_VISIBLE);
    let observed_old = wait_for(&old_seen);
    assert_get_map(&registry, &NAMES, &OLD_VISIBLE);

    apply_visibility(&registry, &reservations, &NEW_VISIBLE);
    stop.store(true, Ordering::Release);
    for reader in readers {
        reader
            .join()
            .expect("reader thread must not observe a partial group transition");
    }

    assert!(observed_new, "no reader observed the committed new visibility map");
    assert!(observed_old, "no reader observed the restored old visibility map");

    assert_get_map(&registry, &NAMES, &NEW_VISIBLE);
    assert!(
        Arc::ptr_eq(
            &resolved_before,
            &registry.get("beta").expect("beta remains visible")
        ),
        "the same callable registration must survive visibility batches"
    );
    assert_eq!(resolved_before.definition().description, "concurrent");
    assert_eq!(hidden_after.definition().name, "alpha");
    assert_eq!(
        hidden_after.definition().description,
        "concurrent",
        "a handle obtained before hiding must remain usable"
    );
    assert_eq!(
        registry.list(),
        vec!["beta".to_string(), "gamma".to_string()]
    );
    assert_eq!(
        definition_names(&registry),
        vec!["beta".to_string(), "gamma".to_string()]
    );
}

fn registry_schema(min_length: usize) -> Value {
    json!({
        "type": "object",
        "properties": {
            "input": {"type": "string", "minLength": min_length}
        },
        "required": ["input"]
    })
}

fn registry_definition(
    name: &str,
    description: &str,
    raw_json_schema: Option<Value>,
) -> ToolDefinition {
    ToolDefinition {
        name: name.to_string(),
        description: description.to_string(),
        parameters: vec![ParameterSpec {
            name: "input".to_string(),
            description: "stub payload".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema,
    }
}

struct MutableTool {
    definition: RwLock<ToolDefinition>,
}

impl MutableTool {
    fn new(definition: ToolDefinition) -> Self {
        Self {
            definition: RwLock::new(definition),
        }
    }

    fn set_definition(&self, definition: ToolDefinition) {
        *self.definition.write().expect("definition lock") = definition;
    }
}

#[async_trait]
impl Tool for MutableTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.read().expect("definition lock").clone()
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!("mutable:{}", args.len()))
    }
}

struct SequencedTool {
    definition_reads: AtomicUsize,
}

impl SequencedTool {
    fn new() -> Self {
        Self {
            definition_reads: AtomicUsize::new(0),
        }
    }

    fn reset_reads(&self) {
        self.definition_reads.store(0, Ordering::Relaxed);
    }
}

#[async_trait]
impl Tool for SequencedTool {
    fn definition(&self) -> ToolDefinition {
        let generation = self.definition_reads.fetch_add(1, Ordering::Relaxed);
        registry_definition(
            "single_snapshot",
            &format!("snapshot-{generation}"),
            Some(registry_schema(generation + 1)),
        )
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!("sequenced:{}", args.len()))
    }
}

struct ScopedTool {
    name: &'static str,
    description: &'static str,
    scoped_reads: AtomicUsize,
    scoped_override: RwLock<Option<ToolDefinition>>,
}

impl ScopedTool {
    fn new(name: &'static str, description: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            description,
            scoped_reads: AtomicUsize::new(0),
            scoped_override: RwLock::new(None),
        })
    }

    fn reset_scoped_reads(&self) {
        self.scoped_reads.store(0, Ordering::Relaxed);
    }

    fn set_scoped_override(&self, definition: Option<ToolDefinition>) {
        *self.scoped_override.write().expect("scoped override lock") = definition;
    }

    fn scoped_description(&self, scope: &Scope) -> String {
        match scope.get_inherited(&keys::TOOL_PRIMARY_MODEL) {
            Ok(Some(model)) => format!("{}|{model}", self.description),
            _ => self.description.to_string(),
        }
    }
}

#[async_trait]
impl Tool for ScopedTool {
    fn definition(&self) -> ToolDefinition {
        registry_definition(self.name, self.description, None)
    }

    fn definition_scoped(&self, scope: &Scope) -> ToolDefinition {
        self.scoped_reads.fetch_add(1, Ordering::Relaxed);
        if let Some(definition) = self
            .scoped_override
            .read()
            .expect("scoped override lock")
            .clone()
        {
            return definition;
        }
        let description = self.scoped_description(scope);
        registry_definition(self.name, &description, None)
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!("scoped:{}", args.len()))
    }
}

fn model_scope(raw: &str) -> Scope {
    let scope = Scope::new_root(Map::new());
    let model = ModelSpec::parse(raw).expect("valid model spec");
    scope.set_local(&keys::TOOL_PRIMARY_MODEL, model);
    scope
}

fn assert_external_value_free<T: std::fmt::Debug>(
    result: CoreResult<T>,
    sensitive_values: &[&str],
) {
    let error = match result {
        Err(error @ CoreError::External { .. }) => error,
        other => panic!("expected CoreError::External, got {other:?}"),
    };
    let rendered = format!("{error} {error:?}");
    for value in sensitive_values {
        assert!(
            !rendered.contains(value),
            "registry error exposed sensitive value {value:?}: {rendered}"
        );
    }
}

#[test]
fn invalid_definitions_do_not_change_ordinary_or_reserved_registrations() {
    let registry = ToolRegistry::new();
    let invalid_schema = Some(json!({
        "type": "SCHEMA_PRIVATE_SENTINEL"
    }));

    let ordinary = Arc::new(MutableTool::new(registry_definition(
        "invalid_ordinary",
        "invalid metadata",
        invalid_schema.clone(),
    )));
    assert_external_value_free(
        registry.register(ordinary),
        &["SCHEMA_PRIVATE_SENTINEL"],
    );
    assert!(!registry.is_reserved("invalid_ordinary"));
    assert!(!registry.is_registered("invalid_ordinary"));
    assert!(registry.get("invalid_ordinary").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());

    let reservation = registry.reserve("reserved_invalid").expect("reserve name");
    let reserved = Arc::new(MutableTool::new(registry_definition(
        "reserved_invalid",
        "invalid metadata",
        invalid_schema,
    )));
    assert_external_value_free(
        registry.register_reserved(
            &reservation,
            reserved.clone(),
            ToolVisibility::Visible,
        ),
        &["SCHEMA_PRIVATE_SENTINEL"],
    );
    assert!(registry.is_reserved("reserved_invalid"));
    assert!(!registry.is_registered("reserved_invalid"));
    assert!(registry.get("reserved_invalid").is_none());

    reserved.set_definition(registry_definition(
        "reserved_invalid",
        "repaired definition",
        None,
    ));
    registry
        .register_reserved(
            &reservation,
            reserved,
            ToolVisibility::Visible,
        )
        .expect("failed validation must preserve the reservation");
    assert!(registry.is_registered("reserved_invalid"));
    assert_eq!(registry.list(), vec!["reserved_invalid".to_string()]);
}

#[test]
fn dynamic_definitions_are_revalidated_for_ordinary_registry_reads() {
    let registry = ToolRegistry::new();
    let changing = Arc::new(MutableTool::new(registry_definition(
        "changing",
        "initial definition",
        None,
    )));
    registry
        .register(changing.clone())
        .expect("register initially valid definition");

    changing.set_definition(registry_definition(
        "changing",
        "invalid current definition",
        Some(json!({"type": "array", "items": {"type": "string"}})),
    ));
    assert!(registry.get("changing").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(registry.is_registered("changing"));
    assert!(!registry.is_reserved("changing"));

    let current = registry_definition(
        "changing",
        "current valid definition",
        Some(registry_schema(2)),
    );
    changing.set_definition(current.clone());
    let (_, snapshot) = registry
        .get_with_definition("changing")
        .expect("valid current definition is exposed");
    assert_eq!(snapshot, current);
    assert_eq!(registry.definitions(None), vec![current]);

    changing.set_definition(registry_definition("renamed", "name mismatch", None));
    assert!(registry.get("changing").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(registry.is_registered("changing"));

    changing.set_definition(registry_definition(
        "changing",
        "restored definition",
        None,
    ));
    assert_eq!(
        registry.get_with_definition("changing").unwrap().1.description,
        "restored definition"
    );
}

#[test]
fn reserved_tool_visibility_tracks_dynamic_validity() {
    let registry = ToolRegistry::new();
    let reservation = registry.reserve("reserved_dynamic").expect("reserve name");
    let changing = Arc::new(MutableTool::new(registry_definition(
        "reserved_dynamic",
        "hidden definition",
        None,
    )));
    registry
        .register_reserved(
            &reservation,
            changing.clone(),
            ToolVisibility::Hidden,
        )
        .expect("bind hidden tool");

    assert!(registry.is_reserved("reserved_dynamic"));
    assert!(registry.is_registered("reserved_dynamic"));
    assert!(registry.get("reserved_dynamic").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());

    changing.set_definition(registry_definition(
        "reserved_dynamic",
        "invalid while hidden",
        Some(json!({"type": "array"})),
    ));
    assert!(registry.get("reserved_dynamic").is_none());
    assert!(registry.definitions(None).is_empty());

    changing.set_definition(registry_definition(
        "reserved_dynamic",
        "visible current definition",
        Some(registry_schema(1)),
    ));
    assert!(registry.get("reserved_dynamic").is_none());
    registry
        .set_visibility(&reservation, ToolVisibility::Visible)
        .expect("show callable registration");
    let (resolved, snapshot) = registry
        .get_with_definition("reserved_dynamic")
        .expect("valid visible definition");
    assert_eq!(snapshot.description, "visible current definition");
    assert_eq!(registry.list(), vec!["reserved_dynamic".to_string()]);
    assert_eq!(registry.definitions(None), vec![snapshot]);

    changing.set_definition(registry_definition(
        "reserved_dynamic",
        "invalid while visible",
        Some(json!({"type": "array"})),
    ));
    assert!(registry.get("reserved_dynamic").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(registry.is_registered("reserved_dynamic"));
    assert!(registry.is_reserved("reserved_dynamic"));

    let current = registry_definition(
        "reserved_dynamic",
        "updated visible definition",
        Some(registry_schema(3)),
    );
    changing.set_definition(current.clone());
    assert_eq!(
        registry.get_with_definition("reserved_dynamic").unwrap().1,
        current
    );

    registry
        .set_visibility(&reservation, ToolVisibility::Hidden)
        .expect("hide callable registration");
    assert!(registry.get("reserved_dynamic").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert_eq!(resolved.definition().description, "updated visible definition");
}

#[test]
fn get_with_definition_reads_and_returns_one_validated_snapshot() {
    let registry = ToolRegistry::new();
    let changing = Arc::new(SequencedTool::new());
    registry
        .register(changing.clone())
        .expect("register valid first snapshot");

    changing.reset_reads();
    let (_, definition) = registry
        .get_with_definition("single_snapshot")
        .expect("definition snapshot is valid");
    assert_eq!(
        changing.definition_reads.load(Ordering::Relaxed),
        1,
        "lookup must not read the dynamic definition twice"
    );
    assert_eq!(definition.description, "snapshot-0");
    assert_eq!(definition.raw_json_schema, Some(registry_schema(1)));
}

#[test]
fn scoped_registry_methods_delegate_default_definition_once() {
    let registry = ToolRegistry::new();
    let changing = Arc::new(SequencedTool::new());
    registry
        .register(changing.clone())
        .expect("register valid first snapshot");
    let scope = model_scope("openai/o3:high");

    changing.reset_reads();
    let (_, definition) = registry
        .get_with_definition_scoped(&scope, "single_snapshot")
        .expect("default scoped lookup delegates to definition");
    assert_eq!(
        changing.definition_reads.load(Ordering::Relaxed),
        1,
        "scoped lookup must not read the unscoped definition twice"
    );
    assert_eq!(definition.description, "snapshot-0");
    assert_eq!(definition.raw_json_schema, Some(registry_schema(1)));

    changing.reset_reads();
    assert_eq!(
        registry.definitions_scoped(&scope, None),
        vec![definition],
        "default scoped definitions delegate to each tool's unscoped definition"
    );
    assert_eq!(
        changing.definition_reads.load(Ordering::Relaxed),
        1,
        "scoped definitions sample each tool's definition once"
    );
}

#[test]
fn scoped_definitions_follow_scope_and_preserve_unscoped_lookup() {
    let registry = ToolRegistry::new();
    let scoped = ScopedTool::new("scoped_tool", "base");
    registry.register(scoped.clone()).expect("register scoped tool");
    registry
        .register(tool("alpha_tool", "alpha"))
        .expect("register alpha tool");

    let first = model_scope("openai/o3:high");
    let second = model_scope("anthropic/claude-sonnet-4:low");

    scoped.reset_scoped_reads();
    let first_definitions = registry.definitions_scoped(&first, None);
    assert_eq!(
        scoped.scoped_reads.load(Ordering::Relaxed),
        1,
        "scoped listing samples each tool once"
    );
    let names: Vec<&str> = first_definitions
        .iter()
        .map(|definition| definition.name.as_str())
        .collect();
    assert_eq!(names, vec!["alpha_tool", "scoped_tool"]);
    assert_eq!(
        first_definitions
            .iter()
            .find(|definition| definition.name == "scoped_tool")
            .expect("scoped tool definition")
            .description,
        "base|openai/o3:high"
    );

    assert_eq!(
        registry
            .definitions(None)
            .into_iter()
            .find(|definition| definition.name == "scoped_tool")
            .expect("unscoped definition")
            .description,
        "base",
        "unscoped lookup remains available and independent of scope"
    );

    let second_definitions = registry.definitions_scoped(&second, None);
    assert_eq!(
        scoped.scoped_reads.load(Ordering::Relaxed),
        2,
        "each scoped call samples the definition independently"
    );
    assert_eq!(
        second_definitions
            .iter()
            .find(|definition| definition.name == "scoped_tool")
            .expect("second scoped definition")
            .description,
        "base|anthropic/claude-sonnet-4:low"
    );

    scoped.reset_scoped_reads();
    let (_, resolved) = registry
        .get_with_definition_scoped(&first, "scoped_tool")
        .expect("visible scoped tool resolves");
    assert_eq!(resolved.description, "base|openai/o3:high");
    assert_eq!(scoped.scoped_reads.load(Ordering::Relaxed), 1);

    let allowlist = vec!["scoped_tool".to_string()];
    let filtered = registry.definitions_scoped(&first, Some(&allowlist));
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].name, "scoped_tool");
    let empty: Vec<String> = Vec::new();
    assert!(registry.definitions_scoped(&first, Some(&empty)).is_empty());
}

#[test]
fn scoped_lookup_respects_visibility_and_dynamic_validity() {
    let scope = model_scope("openai/o3:high");
    let registry = ToolRegistry::new();

    let hidden = registry.reserve("hidden_tool").expect("reserve hidden");
    registry
        .register_reserved(
            &hidden,
            ScopedTool::new("hidden_tool", "hidden"),
            ToolVisibility::Hidden,
        )
        .expect("bind hidden tool");
    registry.reserve("reserved_only").expect("reserve only");
    let visible = registry.reserve("visible_tool").expect("reserve visible");
    let visible_tool = ScopedTool::new("visible_tool", "visible");
    registry
        .register_reserved(
            &visible,
            visible_tool.clone(),
            ToolVisibility::Visible,
        )
        .expect("bind visible tool");

    assert!(registry.is_reserved("reserved_only"));
    assert!(registry
        .get_with_definition_scoped(&scope, "reserved_only")
        .is_none());
    assert!(registry
        .get_with_definition_scoped(&scope, "hidden_tool")
        .is_none());
    let visible_definitions = registry.definitions_scoped(&scope, None);
    assert_eq!(
        visible_definitions
            .iter()
            .map(|definition| definition.name.as_str())
            .collect::<Vec<_>>(),
        vec!["visible_tool"]
    );
    assert_eq!(visible_definitions[0].description, "visible|openai/o3:high");

    visible_tool.set_scoped_override(Some(registry_definition(
        "visible_tool",
        "invalid scoped schema",
        Some(json!({"type": "array"})),
    )));
    assert!(registry
        .get_with_definition_scoped(&scope, "visible_tool")
        .is_none());
    assert!(registry.definitions_scoped(&scope, None).is_empty());
    assert!(registry.is_registered("visible_tool"));
    assert!(
        registry.get("visible_tool").is_some(),
        "unscoped lookup stays available when the scoped definition is invalid"
    );
    assert_eq!(
        registry.definitions(None).len(),
        1,
        "unscoped definitions stay available when the scoped definition is invalid"
    );

    visible_tool.set_scoped_override(Some(registry_definition(
        "renamed_tool",
        "scope name mismatch",
        None,
    )));
    assert!(registry
        .get_with_definition_scoped(&scope, "visible_tool")
        .is_none());
    assert!(registry.definitions_scoped(&scope, None).is_empty());
    assert!(registry.get("visible_tool").is_some());

    visible_tool.set_scoped_override(None);
    registry
        .set_visibility(&visible, ToolVisibility::Hidden)
        .expect("hide visible tool");
    assert!(registry
        .get_with_definition_scoped(&scope, "visible_tool")
        .is_none());
    assert!(registry.definitions_scoped(&scope, None).is_empty());

    registry
        .set_visibility(&visible, ToolVisibility::Visible)
        .expect("reveal visible tool");
    assert!(registry
        .get_with_definition_scoped(&scope, "visible_tool")
        .is_some());
    assert_eq!(registry.definitions_scoped(&scope, None).len(), 1);
}

#[test]
fn concurrent_scoped_lookups_are_isolated_by_scope() {
    let registry = Arc::new(ToolRegistry::new());
    let scoped = ScopedTool::new("scoped_tool", "base");
    registry.register(scoped.clone()).expect("register scoped tool");

    let start = Arc::new(Barrier::new(2));
    let spawn = |model: &'static str| {
        let registry = Arc::clone(&registry);
        let start = Arc::clone(&start);
        let scope = model_scope(model);
        let expected = format!("base|{model}");
        thread::spawn(move || {
            start.wait();
            for _ in 0..256 {
                let definitions = registry.definitions_scoped(&scope, None);
                assert_eq!(definitions.len(), 1);
                assert_eq!(definitions[0].description, expected);
                let (_, definition) = registry
                    .get_with_definition_scoped(&scope, "scoped_tool")
                    .expect("scoped tool resolves in its own scope");
                assert_eq!(definition.description, expected);
            }
        })
    };
    let first = spawn("openai/o3:high");
    let second = spawn("anthropic/claude-sonnet-4:low");
    first.join().expect("first scope reader thread");
    second.join().expect("second scope reader thread");
}

fn bgtask_conflict_definition(
    name: &str,
    raw_json_schema: Option<Value>,
) -> ToolDefinition {
    ToolDefinition {
        name: name.to_string(),
        description: "Reserved bgtask collision".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "input".to_string(),
                description: "stub payload".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "bgtask".to_string(),
                description: "conflicting framework argument".to_string(),
                param_type: ParamType::Object,
                required: false,
                default: None,
            },
        ],
        raw_json_schema,
    }
}

fn bgtask_raw_conflict_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "input": {"type": "string"},
            "bgtask": {"type": "object"},
        },
        "required": ["input"],
    })
}

#[test]
fn registration_rejects_reserved_bgtask_collisions() {
    let registry = ToolRegistry::new();

    let generated = bgtask_conflict_definition("generated_conflict", None);
    assert!(generated.validate().is_ok());
    let generated = Arc::new(MutableTool::new(generated));
    assert_external_value_free(registry.register(generated), &["bgtask"]);
    assert!(!registry.is_registered("generated_conflict"));
    assert!(!registry.is_reserved("generated_conflict"));
    assert!(registry.get("generated_conflict").is_none());

    let raw = bgtask_conflict_definition(
        "raw_conflict",
        Some(bgtask_raw_conflict_schema()),
    );
    assert!(raw.validate().is_ok());
    let raw = Arc::new(MutableTool::new(raw));
    assert_external_value_free(registry.register(raw), &["bgtask"]);
    assert!(!registry.is_registered("raw_conflict"));

    let reservation = registry.reserve("reserved_conflict").expect("reserve name");
    let reserved = bgtask_conflict_definition(
        "reserved_conflict",
        Some(bgtask_raw_conflict_schema()),
    );
    assert!(reserved.validate().is_ok());
    let reserved = Arc::new(MutableTool::new(reserved));
    assert_external_value_free(
        registry.register_reserved(&reservation, reserved, ToolVisibility::Visible),
        &["bgtask"],
    );
    assert!(registry.is_reserved("reserved_conflict"));
    assert!(!registry.is_registered("reserved_conflict"));
    assert!(registry.get("reserved_conflict").is_none());
}

fn description_conflict_definition(
    name: &str,
    raw_json_schema: Option<Value>,
) -> ToolDefinition {
    ToolDefinition {
        name: name.to_string(),
        description: "Reserved description collision".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "input".to_string(),
                description: "stub payload".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "description".to_string(),
                description: "conflicting framework argument".to_string(),
                param_type: ParamType::String,
                required: false,
                default: None,
            },
        ],
        raw_json_schema,
    }
}

#[test]
fn registration_rejects_reserved_description_collisions() {
    let registry = ToolRegistry::new();
    let generated = description_conflict_definition("generated_description", None);
    assert!(generated.validate().is_ok());
    let generated = Arc::new(MutableTool::new(generated));
    assert_external_value_free(registry.register(generated), &["description"]);
    assert!(!registry.is_registered("generated_description"));

    let raw = description_conflict_definition(
        "raw_description",
        Some(json!({
            "type": "object",
            "properties": {
                "input": {"type": "string"},
                "description": {"type": "string"},
            },
            "required": ["input"],
        })),
    );
    assert!(raw.validate().is_ok());
    let raw = Arc::new(MutableTool::new(raw));
    assert_external_value_free(registry.register(raw), &["description"]);
    assert!(!registry.is_registered("raw_description"));

    let reservation = registry
        .reserve("reserved_description")
        .expect("reserve name");
    let reserved = description_conflict_definition("reserved_description", None);
    let reserved = Arc::new(MutableTool::new(reserved));
    assert_external_value_free(
        registry.register_reserved(&reservation, reserved, ToolVisibility::Visible),
        &["description"],
    );
    assert!(registry.is_reserved("reserved_description"));
    assert!(!registry.is_registered("reserved_description"));
}

#[test]
fn dynamic_reserved_bgtask_collisions_are_hidden() {
    let registry = ToolRegistry::new();
    let changing = Arc::new(MutableTool::new(registry_definition(
        "dynamic_conflict",
        "valid initial definition",
        None,
    )));
    registry
        .register(changing.clone())
        .expect("register valid initial definition");

    changing.set_definition(bgtask_conflict_definition("dynamic_conflict", None));
    assert!(registry.get("dynamic_conflict").is_none());
    assert!(registry.get_with_definition("dynamic_conflict").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(registry.is_registered("dynamic_conflict"));

    changing.set_definition(bgtask_conflict_definition(
        "dynamic_conflict",
        Some(bgtask_raw_conflict_schema()),
    ));
    assert!(registry.get("dynamic_conflict").is_none());
    assert!(registry.get_with_definition("dynamic_conflict").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());

    let restored = registry_definition("dynamic_conflict", "restored", None);
    changing.set_definition(restored.clone());
    assert!(registry.get("dynamic_conflict").is_some());
    assert_eq!(registry.definitions(None), vec![restored]);
}

#[test]
fn registration_rejects_parameter_schema_metadata_mismatches() {
    let registry = ToolRegistry::new();
    let mismatched_schema = Some(json!({
        "type": "object",
        "properties": {"input": {"type": "integer"}},
        "required": ["input"],
        "description": "METADATA_PRIVATE_SENTINEL"
    }));

    let ordinary = Arc::new(MutableTool::new(registry_definition(
        "ordinary_mismatch",
        "mismatched metadata",
        mismatched_schema.clone(),
    )));
    assert_external_value_free(
        registry.register(ordinary),
        &["METADATA_PRIVATE_SENTINEL"],
    );
    assert!(!registry.is_reserved("ordinary_mismatch"));
    assert!(!registry.is_registered("ordinary_mismatch"));
    assert!(registry.get("ordinary_mismatch").is_none());

    let reservation = registry.reserve("reserved_mismatch").expect("reserve name");
    let reserved = Arc::new(MutableTool::new(registry_definition(
        "reserved_mismatch",
        "mismatched metadata",
        mismatched_schema,
    )));
    assert_external_value_free(
        registry.register_reserved(
            &reservation,
            reserved,
            ToolVisibility::Visible,
        ),
        &["METADATA_PRIVATE_SENTINEL"],
    );
    assert!(registry.is_reserved("reserved_mismatch"));
    assert!(!registry.is_registered("reserved_mismatch"));
    assert!(registry.get("reserved_mismatch").is_none());
}

#[test]
fn dynamic_registration_tokens_manage_replacement_and_unregistration() {
    let registry = ToolRegistry::new();
    let other = ToolRegistry::new();
    assert_eq!(registry.generation(), 0);

    let first = registry
        .register_dynamic(tool("dynamic_tool_test", "v1"))
        .expect("register dynamic tool");
    assert!(registry.is_registered("dynamic_tool_test"));
    assert_eq!(registry.generation(), 1);
    let resolved_v1 = registry
        .get("dynamic_tool_test")
        .expect("visible dynamic tool");
    assert_eq!(resolved_v1.definition().description, "v1");

    let dropped_clone = first.clone();
    drop(dropped_clone);
    assert!(
        registry.get("dynamic_tool_test").is_some(),
        "dropping a token must not unregister"
    );

    let foreign = other
        .register_dynamic(tool("dynamic_tool_test", "foreign"))
        .expect("foreign dynamic registration");
    assert_external_value_free(
        registry.unregister(&foreign),
        &["foreign", "dynamic_tool_test"],
    );
    assert!(registry.is_registered("dynamic_tool_test"));
    assert_eq!(registry.generation(), 1);

    let replacement = registry
        .replace(&first, tool("dynamic_tool_test", "v2"))
        .expect("replace dynamic tool");
    assert_eq!(registry.generation(), 2);
    assert_eq!(
        registry
            .get("dynamic_tool_test")
            .expect("visible replacement")
            .definition()
            .description,
        "v2"
    );
    assert_eq!(
        resolved_v1.definition().description,
        "v1",
        "an already-resolved handle remains usable after replacement"
    );

    assert_external_value_free(registry.unregister(&first), &["dynamic_tool_test"]);
    assert_external_value_free(
        registry.replace(&first, tool("dynamic_tool_test", "v3")),
        &["dynamic_tool_test", "v3"],
    );
    assert_eq!(registry.generation(), 2);
    assert_eq!(
        registry
            .get("dynamic_tool_test")
            .expect("old token must not mutate the entry")
            .definition()
            .description,
        "v2"
    );

    assert_external_value_free(
        registry.replace(&replacement, tool("wrong_name", "v3")),
        &["wrong_name", "v3"],
    );
    assert_eq!(registry.generation(), 2);
    assert_eq!(
        registry
            .get("dynamic_tool_test")
            .expect("current token remains valid")
            .definition()
            .description,
        "v2"
    );

    registry
        .unregister(&replacement)
        .expect("unregister current generation");
    assert_eq!(registry.generation(), 3);
    assert!(!registry.is_registered("dynamic_tool_test"));
    assert!(registry.get("dynamic_tool_test").is_none());
    assert_external_value_free(registry.unregister(&replacement), &["dynamic_tool_test"]);
    assert_external_value_free(
        registry.replace(&replacement, tool("dynamic_tool_test", "v4")),
        &["dynamic_tool_test", "v4"],
    );
    assert_eq!(registry.generation(), 3);

    let fresh = registry
        .register_dynamic(tool("dynamic_tool_test", "fresh"))
        .expect("re-register freed name");
    assert_eq!(registry.generation(), 4);
    assert_external_value_free(
        registry.register_dynamic(tool("dynamic_tool_test", "duplicate-secret")),
        &["duplicate-secret"],
    );
    assert_eq!(registry.generation(), 4);
    assert_external_value_free(registry.unregister(&replacement), &["dynamic_tool_test"]);
    assert_eq!(
        registry
            .get("dynamic_tool_test")
            .expect("fresh registration remains")
            .definition()
            .description,
        "fresh"
    );

    registry.unregister(&fresh).expect("unregister fresh");
    assert_eq!(registry.generation(), 5);
    registry
        .reserve("dynamic_tool_test")
        .expect("reserve freed name");
    assert_eq!(registry.generation(), 5);
    assert_external_value_free(registry.unregister(&fresh), &["dynamic_tool_test"]);
    assert_external_value_free(
        registry.register_dynamic(tool("dynamic_tool_test", "reserved-collision")),
        &["reserved-collision"],
    );
    assert!(registry.is_reserved("dynamic_tool_test"));
    assert!(!registry.is_registered("dynamic_tool_test"));
    assert_eq!(registry.generation(), 5);
}

#[test]
fn registry_generation_tracks_mutation_kinds() {
    let registry = ToolRegistry::new();
    assert_eq!(registry.generation(), 0);

    registry.reserve("reserved_gen").expect("reserve");
    assert_eq!(registry.generation(), 0, "reservation is not a mutation");

    registry.register(tool("alpha_gen", "a")).expect("register");
    assert_eq!(registry.generation(), 1);

    let reserved = registry.reserve("beta_gen").expect("reserve beta");
    registry
        .register_reserved(
            &reserved,
            tool("beta_gen", "b"),
            ToolVisibility::Visible,
        )
        .expect("bind reserved");
    assert_eq!(registry.generation(), 2);

    registry
        .set_visibility(&reserved, ToolVisibility::Hidden)
        .expect("set visibility");
    assert_eq!(registry.generation(), 3);

    let empty_batch: &[(&ToolReservation, ToolVisibility)] = &[];
    registry
        .set_visibility_batch(empty_batch)
        .expect("empty visibility batch");
    assert_eq!(registry.generation(), 3);

    let unbound = registry.reserve("unbound_gen").expect("reserve unbound");
    assert_external(registry.set_visibility(&unbound, ToolVisibility::Visible));
    assert_external(registry.set_visibility_batch(&[(&unbound, ToolVisibility::Visible)]));
    assert_eq!(registry.generation(), 3);

    registry
        .set_visibility_batch(&[(&reserved, ToolVisibility::Visible)])
        .expect("non-empty visibility batch");
    assert_eq!(registry.generation(), 4);

    assert_external(registry.register(tool("alpha_gen", "duplicate-secret")));
    assert_eq!(registry.generation(), 4);

    let dynamic = registry
        .register_dynamic(tool("gamma_gen", "g"))
        .expect("dynamic register");
    assert_eq!(registry.generation(), 5);
    let dynamic_replacement = registry
        .replace(&dynamic, tool("gamma_gen", "g2"))
        .expect("dynamic replace");
    assert_eq!(registry.generation(), 6);
    registry
        .unregister(&dynamic_replacement)
        .expect("dynamic unregister");
    assert_eq!(registry.generation(), 7);
}

fn update_overlay(scope: &Scope, update: impl FnOnce(&mut ToolOverlay)) {
    scope
        .update_local(&keys::TOOL_OVERLAY, |overlay| update(overlay))
        .expect("update overlay")
        .expect("overlay key must be present locally");
}

fn overlay_added_names(overlay: &ToolOverlay) -> Vec<&str> {
    overlay.added().map(|(name, _)| name).collect()
}

fn overlay_added_description(overlay: &ToolOverlay, name: &str) -> Option<String> {
    overlay
        .added()
        .find(|(entry_name, _)| *entry_name == name)
        .map(|(_, entry)| entry.tool.definition().description)
}

#[test]
fn tool_overlay_composes_root_to_self_and_preserves_hide_monotonicity() {
    const SECRET_TOOL_DESCRIPTION: &str = "overlay-handle-secret";

    let root = Scope::new_root(Map::new());
    let child = root.fork();
    let grandchild = child.fork();

    let mut root_overlay = ToolOverlay::new();
    root_overlay
        .insert("ext-root", tool("shared_overlay", "root-shared"))
        .expect("root insert shared");
    root_overlay
        .insert("ext-root", tool("root_only", "root-only"))
        .expect("root insert root_only");
    root_overlay.hide("blocked_by_root");
    root.set_local(&keys::TOOL_OVERLAY, root_overlay);

    child.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    update_overlay(&child, |overlay| {
        overlay
            .insert("ext-a", tool("shared_overlay", "child-shared"))
            .expect("child insert shared");
    });
    update_overlay(&child, |overlay| {
        overlay
            .insert("ext-b", tool("child_only", SECRET_TOOL_DESCRIPTION))
            .expect("child insert child_only");
    });
    update_overlay(&child, |overlay| overlay.hide("child_hidden"));
    update_overlay(&child, |overlay| {
        overlay.unhide_local("blocked_by_root");
        overlay
            .insert("ext-b", tool("blocked_by_root", "child-blocked"))
            .expect("child insert blocked");
    });

    grandchild.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    update_overlay(&grandchild, |overlay| {
        overlay.unhide_local("blocked_by_root");
        overlay
            .insert("ext-g", tool("shared_overlay", "grandchild-shared"))
            .expect("grandchild insert shared");
        overlay
            .insert("ext-g", tool("blocked_by_root", "grandchild-blocked"))
            .expect("grandchild insert blocked");
        overlay.hide("child_only");
    });

    let child_merged = ToolOverlay::merge_inherited(&child).expect("merge child overlay");
    assert_eq!(
        overlay_added_description(&child_merged, "shared_overlay").as_deref(),
        Some("child-shared"),
        "a closer unreserved addition overrides an earlier addition"
    );
    assert_eq!(
        overlay_added_description(&child_merged, "root_only").as_deref(),
        Some("root-only")
    );
    assert_eq!(
        overlay_added_description(&child_merged, "child_only").as_deref(),
        Some(SECRET_TOOL_DESCRIPTION)
    );
    assert_eq!(
        overlay_added_names(&child_merged),
        vec!["child_only", "root_only", "shared_overlay"],
        "added names are deterministic and exclude hidden entries"
    );
    assert!(child_merged.is_hidden("blocked_by_root"));
    assert!(
        !overlay_added_names(&child_merged).contains(&"blocked_by_root"),
        "a descendant hide cannot be undone by a child insert or local unhide"
    );
    assert!(child_merged.is_hidden("child_hidden"));
    let shared_entry = child_merged
        .added()
        .find(|(name, _)| *name == "shared_overlay")
        .map(|(_, entry)| entry)
        .expect("shared entry present");
    assert_eq!(shared_entry.origin, "ext-a");
    assert_eq!(shared_entry.allowlist_mode, OverlayAllowlistMode::RequireAllowlist);

    let debug = format!("{child_merged:?}");
    assert!(debug.contains("<redacted tool>"));
    assert!(debug.contains("ext-a"));
    assert!(
        !debug.contains(SECRET_TOOL_DESCRIPTION),
        "overlay Debug must redact tool handles: {debug}"
    );

    let grandchild_merged =
        ToolOverlay::merge_inherited(&grandchild).expect("merge grandchild overlay");
    assert_eq!(
        overlay_added_description(&grandchild_merged, "shared_overlay").as_deref(),
        Some("grandchild-shared")
    );
    assert_eq!(
        overlay_added_description(&grandchild_merged, "root_only").as_deref(),
        Some("root-only")
    );
    assert!(
        grandchild_merged.is_hidden("blocked_by_root"),
        "the ancestor hide remains merged despite grandchild unhide_local and insert"
    );
    assert!(grandchild_merged.is_hidden("child_only"));
    assert_eq!(
        overlay_added_names(&grandchild_merged),
        vec!["root_only", "shared_overlay"]
    );

    let root_merged = ToolOverlay::merge_inherited(&root).expect("merge root overlay");
    assert_eq!(
        overlay_added_description(&root_merged, "shared_overlay").as_deref(),
        Some("root-shared"),
        "child and grandchild updates never mutate the root value"
    );
    assert!(root_merged.is_hidden("blocked_by_root"));
    assert_eq!(
        overlay_added_names(&root_merged),
        vec!["root_only", "shared_overlay"]
    );

    let mut local = ToolOverlay::new();
    local
        .insert("ext-local", tool("local_tool", "local"))
        .expect("local insert");
    assert!(local.remove_local("local_tool").is_some());
    assert!(local.remove_local("local_tool").is_none());
    assert!(local.added().next().is_none());

    let mut invalid = ToolOverlay::new();
    assert_external_value_free(invalid.insert(" ", tool("bad_origin", "bad")), &["bad"]);
    let invalid_definition = Arc::new(MutableTool::new(registry_definition(
        "bad_overlay_definition",
        "invalid",
        Some(json!({"type": "array"})),
    )));
    assert_external_value_free(
        invalid.insert("ext-invalid", invalid_definition),
        &["bad_overlay_definition"],
    );
    assert!(invalid.added().next().is_none());
}

#[test]
fn effective_resolution_applies_overlay_reserved_shadowing_and_allowlists() {
    let registry = ToolRegistry::new();
    let registry_override = tool("override_tool", "registry-override");
    registry
        .register(registry_override.clone())
        .expect("register override");
    registry.register(tool("base_tool", "base")).expect("register base");
    registry
        .register(tool("hidden_base", "hidden-base"))
        .expect("register hidden base");
    let builtin_reservation = registry.reserve("builtin_tool").expect("reserve builtin");
    let builtin_handle = tool("builtin_tool", "builtin");
    registry
        .register_reserved(&builtin_reservation, builtin_handle.clone(), ToolVisibility::Visible)
        .expect("bind builtin");
    registry
        .reserve("reserved_only")
        .expect("reserve reservation-only");
    let bridge_reservation = registry
        .reserve(DYNAMIC_TOOL_BRIDGE_NAME)
        .expect("reserve dynamic bridge name");
    registry
        .register_reserved(
            &bridge_reservation,
            tool(DYNAMIC_TOOL_BRIDGE_NAME, "bridge"),
            ToolVisibility::Visible,
        )
        .expect("bind bridge");
    assert_eq!(DYNAMIC_TOOL_BRIDGE_NAME, "dynamic_tool");

    let mut overlay = ToolOverlay::new();
    overlay
        .insert("ext", tool("override_tool", "overlay-override"))
        .expect("overlay override");
    overlay
        .insert("ext", tool("only_overlay", "overlay-only"))
        .expect("overlay only");
    overlay
        .insert("ext", tool("builtin_tool", "overlay-shadow-attempt"))
        .expect("overlay reserved shadow");
    overlay
        .insert("ext", tool("reserved_only", "overlay-reserved"))
        .expect("overlay reservation-only shadow");
    overlay
        .insert(
            "ext",
            tool(DYNAMIC_TOOL_BRIDGE_NAME, "overlay-bridge-shadow"),
        )
        .expect("overlay bridge shadow");
    overlay
        .insert("ext", tool("hidden_by_overlay", "hidden"))
        .expect("overlay hidden entry");
    overlay.hide("hidden_base");
    overlay.hide("hidden_by_overlay");

    let scope = Scope::new_root(Map::new());

    let (resolved_override, override_definition) = registry
        .resolve_effective_tool(&scope, None, &overlay, "override_tool")
        .expect("overlay overrides unreserved base");
    assert_eq!(override_definition.description, "overlay-override");
    assert!(!Arc::ptr_eq(&resolved_override, &registry_override));

    let (resolved_builtin, builtin_definition) = registry
        .resolve_effective_tool(&scope, None, &overlay, "builtin_tool")
        .expect("reserved built-in remains resolvable");
    assert!(Arc::ptr_eq(&resolved_builtin, &builtin_handle));
    assert_eq!(builtin_definition.description, "builtin");
    let (resolved_bridge, bridge_definition) = registry
        .resolve_effective_tool(&scope, None, &overlay, DYNAMIC_TOOL_BRIDGE_NAME)
        .expect("reserved bridge remains resolvable");
    assert_eq!(bridge_definition.description, "bridge");
    assert_eq!(resolved_bridge.definition().name, DYNAMIC_TOOL_BRIDGE_NAME);

    assert!(
        registry
            .resolve_effective_tool(&scope, None, &overlay, "reserved_only")
            .is_none(),
        "overlay additions cannot claim a reservation-only reserved name"
    );
    assert!(registry
        .resolve_effective_tool(&scope, None, &overlay, "hidden_base")
        .is_none());
    assert!(registry
        .resolve_effective_tool(&scope, None, &overlay, "hidden_by_overlay")
        .is_none());
    assert!(registry
        .resolve_effective_tool(&scope, None, &overlay, "only_overlay")
        .is_some());

    let all_effective = registry.definitions_effective_scoped(&scope, None, &overlay);
    let all_names: Vec<&str> = all_effective
        .iter()
        .map(|definition| definition.name.as_str())
        .collect();
    assert_eq!(
        all_names,
        vec![
            "base_tool",
            "builtin_tool",
            DYNAMIC_TOOL_BRIDGE_NAME,
            "only_overlay",
            "override_tool"
        ]
    );
    assert_eq!(
        all_effective
            .iter()
            .find(|definition| definition.name == "override_tool")
            .expect("override effective definition")
            .description,
        "overlay-override"
    );
    assert_eq!(
        all_effective
            .iter()
            .find(|definition| definition.name == "builtin_tool")
            .expect("builtin effective definition")
            .description,
        "builtin"
    );
    for name in &all_names {
        assert!(
            registry
                .resolve_effective_tool(&scope, None, &overlay, name)
                .is_some(),
            "effective discovery and resolution must agree for {name}"
        );
    }
    for absent in [
        "hidden_base",
        "hidden_by_overlay",
        "reserved_only",
    ] {
        assert!(registry
            .resolve_effective_tool(&scope, None, &overlay, absent)
            .is_none());
    }

    let allowlist = vec![
        "base_tool".to_string(),
        "builtin_tool".to_string(),
        "override_tool".to_string(),
    ];
    let allowed_names: Vec<String> = registry
        .definitions_effective_scoped(&scope, Some(allowlist.as_slice()), &overlay)
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    assert_eq!(
        allowed_names,
        vec![
            "base_tool".to_string(),
            "builtin_tool".to_string(),
            "override_tool".to_string()
        ]
    );
    for name in ["only_overlay", DYNAMIC_TOOL_BRIDGE_NAME] {
        assert!(registry
            .resolve_effective_tool(&scope, Some(allowlist.as_slice()), &overlay, name)
            .is_none());
    }
    for name in ["base_tool", "builtin_tool", "override_tool"] {
        assert!(registry
            .resolve_effective_tool(&scope, Some(allowlist.as_slice()), &overlay, name)
            .is_some());
    }

    let empty_allowlist: Vec<String> = Vec::new();
    assert!(registry
        .definitions_effective_scoped(&scope, Some(empty_allowlist.as_slice()), &overlay)
        .is_empty());
    assert!(registry
        .resolve_effective_tool(
            &scope,
            Some(empty_allowlist.as_slice()),
            &overlay,
            "base_tool"
        )
        .is_none());
}

#[test]
fn effective_resolution_samples_one_scoped_definition_and_omits_invalid_overlays() {
    let registry = ToolRegistry::new();
    let scoped = ScopedTool::new("scoped_effective", "base");
    registry
        .register(scoped.clone())
        .expect("register scoped tool");
    let scope = model_scope("openai/o3:high");
    let overlay = ToolOverlay::new();

    scoped.reset_scoped_reads();
    let (_, definition) = registry
        .resolve_effective_tool(&scope, None, &overlay, "scoped_effective")
        .expect("scoped tool resolves");
    assert_eq!(definition.description, "base|openai/o3:high");
    assert_eq!(
        scoped.scoped_reads.load(Ordering::Relaxed),
        1,
        "resolution samples definition_scoped once"
    );

    scoped.reset_scoped_reads();
    let definitions = registry.definitions_effective_scoped(&scope, None, &overlay);
    assert_eq!(definitions.len(), 1);
    assert_eq!(definitions[0].description, "base|openai/o3:high");
    assert_eq!(
        scoped.scoped_reads.load(Ordering::Relaxed),
        1,
        "effective discovery samples definition_scoped once"
    );

    let changing = Arc::new(MutableTool::new(registry_definition(
        "dynamic_overlay",
        "valid",
        None,
    )));
    let mut overlay = ToolOverlay::new();
    overlay
        .insert("ext", changing.clone())
        .expect("insert valid overlay tool");
    assert!(registry
        .resolve_effective_tool(&scope, None, &overlay, "dynamic_overlay")
        .is_some());
    changing.set_definition(registry_definition(
        "dynamic_overlay",
        "invalid",
        Some(json!({"type": "array"})),
    ));
    assert!(
        registry
            .resolve_effective_tool(&scope, None, &overlay, "dynamic_overlay")
            .is_none(),
        "invalid current overlay definitions are omitted"
    );
    assert!(registry
        .definitions_effective_scoped(&scope, None, &overlay)
        .iter()
        .all(|definition| definition.name != "dynamic_overlay"));
}

#[test]
fn cache_epoch_validates_sorts_and_pins_baseline_independently() {
    let definition_alpha = registry_definition("alpha_epoch", "alpha", None);
    let definition_beta =
        registry_definition("beta_epoch", "beta", Some(registry_schema(1)));
    let epoch = ToolCacheEpoch::new(
        7,
        42,
        vec![definition_beta.clone(), definition_alpha.clone()],
    )
    .expect("valid epoch");
    assert_eq!(epoch.epoch_id(), 7);
    assert_eq!(epoch.registry_generation(), 42);
    let names: Vec<&str> = epoch
        .definitions()
        .iter()
        .map(|definition| definition.name.as_str())
        .collect();
    assert_eq!(names, vec!["alpha_epoch", "beta_epoch"]);
    assert_eq!(epoch.definitions()[0], definition_alpha);
    assert_eq!(epoch.definitions()[1], definition_beta);
    assert!(epoch.contains_name("alpha_epoch"));
    assert!(epoch.contains_name("beta_epoch"));
    assert!(!epoch.contains_name("gamma_epoch"));

    assert_external_value_free(
        ToolCacheEpoch::new(
            1,
            1,
            vec![definition_alpha.clone(), definition_alpha.clone()],
        ),
        &["alpha_epoch"],
    );
    let invalid = registry_definition(
        "invalid_epoch",
        "invalid",
        Some(json!({"type": "array"})),
    );
    assert_external_value_free(
        ToolCacheEpoch::new(1, 1, vec![invalid]),
        &["invalid_epoch"],
    );

    let registry = ToolRegistry::new();
    registry
        .register(tool("alpha_epoch", "alpha"))
        .expect("register alpha");
    let scope = Scope::new_root(Map::new());
    let overlay = ToolOverlay::new();
    let baseline = registry.definitions_effective_scoped(&scope, None, &overlay);
    let epoch = ToolCacheEpoch::new(1, registry.generation(), baseline)
        .expect("effective definitions form a valid epoch");
    let snapshot = epoch.definitions().to_vec();
    assert_eq!(epoch.registry_generation(), registry.generation());

    registry
        .register(tool("beta_epoch", "beta"))
        .expect("register beta after epoch");
    assert!(registry.generation() > epoch.registry_generation());
    assert_eq!(
        epoch.definitions(),
        snapshot.as_slice(),
        "later registry mutations never rewrite an existing epoch baseline"
    );
    assert!(!epoch.contains_name("beta_epoch"));
    assert_eq!(epoch.clone().definitions(), epoch.definitions());
}
