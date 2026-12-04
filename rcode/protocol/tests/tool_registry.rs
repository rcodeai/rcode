//! `PROTO-ACC-04..06`: `ToolRegistry` duplicate rejection, lookup, deterministic listing,
//! allowlist filtering, reservation ownership, and atomic visibility transitions
//! (`PROTO-API-04`, `PROTO-INV-03`).
//!
//! CTR-INV-07: every test owns its own registry and tool instances.

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    ParamType, ParameterSpec, Tool, ToolDefinition, ToolRegistry, ToolReservation, ToolVisibility,
    WorkspacePolicy,
};
use serde_json::{Map, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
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
    let reservation = registry.reserve("read_file").expect("reserve read_file");
    let foreign = other.reserve("read_file").expect("foreign reserve read_file");

    assert_external(registry.register_reserved(
        &foreign,
        tool("read_file", "foreign"),
        ToolVisibility::Visible,
    ));
    assert!(!registry.is_registered("read_file"));
    assert!(registry.get("read_file").is_none());

    assert_external(registry.register_reserved(
        &reservation,
        tool("write_file", "wrong name"),
        ToolVisibility::Visible,
    ));
    assert!(!registry.is_registered("read_file"));
    assert!(!registry.is_registered("write_file"));
    assert!(registry.list().is_empty());

    registry
        .register_reserved(
            &reservation,
            tool("read_file", "reads"),
            ToolVisibility::Visible,
        )
        .expect("bind matching reserved tool");
    assert!(registry.is_registered("read_file"));
    assert_eq!(
        registry.get("read_file").expect("visible").definition().description,
        "reads"
    );

    assert_external(registry.register_reserved(
        &reservation,
        tool("read_file", "replacement"),
        ToolVisibility::Hidden,
    ));
    assert_eq!(
        registry.get("read_file").expect("original retained").definition().description,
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

    let reservation_only = registry.reserve("read_file").expect("reserve reservation-only");
    assert_external(registry.set_visibility(&reservation_only, ToolVisibility::Visible));

    let write = registry.reserve("write_file").expect("reserve write_file");
    registry
        .register_reserved(
            &write,
            tool("write_file", "writes"),
            ToolVisibility::Visible,
        )
        .expect("bind write_file");

    let foreign_write = other.reserve("write_file").expect("foreign reserve write_file");
    assert_external(registry.set_visibility(&foreign_write, ToolVisibility::Hidden));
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
