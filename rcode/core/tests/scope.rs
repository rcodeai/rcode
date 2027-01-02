//! `CORE-ACC-01`: standalone and forked scopes, local/inherited state, typed services, and
//! hierarchical cancellation isolation.
//!
//! CTR-INV-07: every test owns its own `Scope::new_root` tree; no process-global state is touched.

use rcode_core::{ConfigDocument, ConfigReloadStatus, ConfigSnapshot, CoreError, Scope, StateKey};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const NAME_KEY: StateKey<String> = StateKey::new("test.name");
const COUNT_KEY: StateKey<u64> = StateKey::new("test.count");
const U32_KEY: StateKey<u32> = StateKey::new("test.typed");
const U64_KEY: StateKey<u64> = StateKey::new("test.typed");

fn empty_config() -> ConfigDocument {
    ConfigDocument::new()
}

trait Greeter: Send + Sync {
    fn greet(&self) -> String;
}

struct English;

impl Greeter for English {
    fn greet(&self) -> String {
        "hello".to_string()
    }
}

struct French;

impl Greeter for French {
    fn greet(&self) -> String {
        "bonjour".to_string()
    }
}

#[test]
fn standalone_root_scope_exposes_fresh_primitives() {
    let mut document = ConfigDocument::new();
    document.insert(
        "feature".to_string(),
        serde_json::json!({ "enabled": true }),
    );
    let root = Scope::new_root(document);
    let other = Scope::new_root(empty_config());

    assert_eq!(root.parent_id(), None);
    assert_eq!(root.lineage().as_ref(), &[root.id()]);
    assert_ne!(root.id(), other.id());
    assert_eq!(root.config().version(), 1);
    assert_eq!(
        root.config().raw_section("feature"),
        Some(&serde_json::json!({ "enabled": true }))
    );
    assert!(!root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    assert!(root.service::<u32>().is_none());
}

#[test]
fn fork_isolates_local_state_and_inherits_parent_state() {
    let root = Scope::new_root(empty_config());
    root.set_local(&NAME_KEY, "root".to_string());

    let child = root.fork();
    assert_eq!(child.parent_id(), Some(root.id()));
    assert_eq!(child.lineage().as_ref(), &[root.id(), child.id()]);
    assert_eq!(child.get_local(&NAME_KEY).unwrap(), None);
    assert_eq!(
        child.get_inherited(&NAME_KEY).unwrap(),
        Some("root".to_string())
    );

    child.set_local(&NAME_KEY, "child".to_string());
    assert_eq!(
        child.get_inherited(&NAME_KEY).unwrap(),
        Some("child".to_string())
    );
    assert_eq!(root.get_local(&NAME_KEY).unwrap(), Some("root".to_string()));

    let sibling = root.fork();
    assert_eq!(sibling.get_local(&NAME_KEY).unwrap(), None);
    assert_eq!(
        sibling.get_inherited(&NAME_KEY).unwrap(),
        Some("root".to_string())
    );
}

#[test]
fn update_local_is_atomic_across_threads() {
    let root = Scope::new_root(empty_config());
    assert_eq!(
        root.update_local(&COUNT_KEY, |value| *value += 1).unwrap(),
        None
    );

    root.set_local(&COUNT_KEY, 0u64);
    let previous = root
        .update_local(&COUNT_KEY, |value| {
            let previous = *value;
            *value += 1;
            previous
        })
        .unwrap();
    assert_eq!(previous, Some(0));

    let threads = (0..8)
        .map(|_| {
            let scope = root.clone();
            std::thread::spawn(move || {
                for _ in 0..250 {
                    scope
                        .update_local(&COUNT_KEY, |value| *value += 1)
                        .unwrap();
                }
            })
        })
        .collect::<Vec<_>>();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(root.get_local(&COUNT_KEY).unwrap(), Some(2001));
}

#[test]
fn state_type_mismatch_is_reported() {
    let root = Scope::new_root(empty_config());
    root.set_local(&U32_KEY, 7u32);

    match root.get_local(&U64_KEY) {
        Err(CoreError::StateTypeMismatch { key, expected }) => {
            assert_eq!(key, "test.typed");
            assert_eq!(expected, "u64");
        }
        other => panic!("expected StateTypeMismatch, got {other:?}"),
    }
    assert!(matches!(
        root.update_local(&U64_KEY, |_| ()),
        Err(CoreError::StateTypeMismatch { .. })
    ));
    assert!(matches!(
        root.remove_local(&U64_KEY),
        Err(CoreError::StateTypeMismatch { .. })
    ));

    let child = root.fork();
    assert!(matches!(child.get_local(&U64_KEY), Ok(None)));
    assert!(matches!(
        child.get_inherited(&U64_KEY),
        Err(CoreError::StateTypeMismatch { .. })
    ));
    assert_eq!(child.get_inherited(&U32_KEY).unwrap(), Some(7));
}

#[test]
fn get_ordered_local_values_returns_lineage_locals_root_to_self() {
    let root = Scope::new_root(empty_config());
    assert_eq!(
        root.get_ordered_local_values(&NAME_KEY).unwrap(),
        Vec::<String>::new()
    );

    root.set_local(&NAME_KEY, "root".to_string());
    let child = root.fork();
    let grandchild = child.fork();
    grandchild.set_local(&NAME_KEY, "grandchild".to_string());
    let leaf = grandchild.fork();
    leaf.set_local(&NAME_KEY, "leaf".to_string());

    // Missing scopes are omitted and shadowed values remain ordered root-to-self.
    assert_eq!(
        child.get_ordered_local_values(&NAME_KEY).unwrap(),
        vec!["root".to_string()]
    );
    assert_eq!(
        grandchild.get_ordered_local_values(&NAME_KEY).unwrap(),
        vec!["root".to_string(), "grandchild".to_string()]
    );
    assert_eq!(
        leaf.get_ordered_local_values(&NAME_KEY).unwrap(),
        vec![
            "root".to_string(),
            "grandchild".to_string(),
            "leaf".to_string()
        ]
    );

    // Type mismatch anywhere along the chain surfaces as StateTypeMismatch.
    let wrong = StateKey::<u64>::new("test.name");
    assert!(matches!(
        leaf.get_ordered_local_values(&wrong),
        Err(CoreError::StateTypeMismatch { .. })
    ));
}

#[test]
fn remove_local_returns_removed_value() {
    let root = Scope::new_root(empty_config());
    root.set_local(&NAME_KEY, "value".to_string());
    assert_eq!(
        root.remove_local(&NAME_KEY).unwrap(),
        Some("value".to_string())
    );
    assert_eq!(root.remove_local(&NAME_KEY).unwrap(), None);
}

#[test]
fn services_support_concrete_and_dyn_types_with_child_shadowing() {
    let root = Scope::new_root(empty_config());
    root.register_service::<u32>(Arc::new(7)).unwrap();
    root.register_service::<dyn Greeter>(Arc::new(English)).unwrap();
    assert!(matches!(
        root.register_service::<u32>(Arc::new(8)),
        Err(CoreError::DuplicateService(_))
    ));

    assert_eq!(*root.service::<u32>().unwrap(), 7);
    assert_eq!(root.require_service::<dyn Greeter>().unwrap().greet(), "hello");

    let child = root.fork();
    assert_eq!(*child.require_service::<u32>().unwrap(), 7);
    assert_eq!(child.require_service::<dyn Greeter>().unwrap().greet(), "hello");
    // CORE-API-03/CTR-API-01: `get_or_init_service` on a child reuses the parent-registered
    // capability, so the child's initializer MUST never run.
    let inherited =
        child.get_or_init_service::<dyn Greeter, _>(|| panic!("initializer must not run"));
    assert_eq!(inherited.greet(), "hello");

    child
        .register_service::<dyn Greeter>(Arc::new(French))
        .unwrap();
    assert_eq!(child.require_service::<dyn Greeter>().unwrap().greet(), "bonjour");
    assert_eq!(root.require_service::<dyn Greeter>().unwrap().greet(), "hello");
    assert_eq!(root.fork().require_service::<dyn Greeter>().unwrap().greet(), "hello");

    let fresh = Scope::new_root(empty_config());
    assert!(matches!(
        fresh.require_service::<dyn Greeter>(),
        Err(CoreError::ServiceMissing(_))
    ));
}

#[test]
fn get_or_init_service_initializes_once_and_inherits() {
    let root = Scope::new_root(empty_config());
    let initializations = Arc::new(AtomicU64::new(0));

    let first = {
        let counter = Arc::clone(&initializations);
        root.get_or_init_service::<AtomicU64, _>(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Arc::new(AtomicU64::new(42))
        })
    };
    let second = root.get_or_init_service::<AtomicU64, _>(|| {
        initializations.fetch_add(1, Ordering::SeqCst);
        Arc::new(AtomicU64::new(0))
    });
    assert_eq!(initializations.load(Ordering::SeqCst), 1);
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(second.load(Ordering::SeqCst), 42);

    let child = root.fork();
    // CORE-API-03/CTR-API-01: the child must inherit the parent-provided service and MUST NOT
    // invoke its own initializer (guarded here by the shared initialization counter).
    let inherited = child.get_or_init_service::<AtomicU64, _>(|| {
        initializations.fetch_add(1, Ordering::SeqCst);
        Arc::new(AtomicU64::new(0))
    });
    assert!(Arc::ptr_eq(&inherited, &first));
    assert_eq!(inherited.load(Ordering::SeqCst), 42);
    assert_eq!(initializations.load(Ordering::SeqCst), 1);

    let child_greeter = child.get_or_init_service::<dyn Greeter, _>(|| Arc::new(French));
    assert_eq!(child_greeter.greet(), "bonjour");
    // CORE-API-03/CTR-API-01: lazy initialization registers on the calling scope only; a parent
    // never observes child-local services, and later initializers on that scope are not called.
    assert!(matches!(
        root.require_service::<dyn Greeter>(),
        Err(CoreError::ServiceMissing(_))
    ));
    let again = child.get_or_init_service::<dyn Greeter, _>(|| Arc::new(English));
    assert!(Arc::ptr_eq(&again, &child_greeter));
    assert_eq!(again.greet(), "bonjour");
}

#[test]
fn child_cancel_never_reaches_parent_or_siblings() {
    let root = Scope::new_root(empty_config());
    let child = root.fork();
    let sibling = root.fork();
    let grandchild = child.fork();

    child.cancel();
    assert!(child.cancellation().is_cancelled());
    assert!(grandchild.cancellation().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(!sibling.cancellation().is_cancelled());
}

#[test]
fn parent_cancel_reaches_all_descendants() {
    let root = Scope::new_root(empty_config());
    let child = root.fork();
    let grandchild = child.fork();
    let sibling = root.fork();

    root.cancel();
    assert!(root.cancellation().is_cancelled());
    assert!(child.cancellation().is_cancelled());
    assert!(grandchild.cancellation().is_cancelled());
    assert!(sibling.cancellation().is_cancelled());
}

#[test]
fn request_shutdown_from_descendant_fires_only_the_root_shutdown_intent() {
    let root = Scope::new_root(empty_config());
    let child = root.fork();
    let grandchild = child.fork();
    let sibling = root.fork();

    grandchild.request_shutdown();
    assert!(root.shutdown_signal().is_cancelled());
    for scope in [&root, &child, &grandchild, &sibling] {
        assert!(scope.shutdown_signal().is_cancelled());
        assert!(!scope.cancellation().is_cancelled());
    }
}

#[test]
fn request_forced_shutdown_cancels_the_root_work_tree_only() {
    let root = Scope::new_root(empty_config());
    let child = root.fork();
    let grandchild = child.fork();
    let sibling = root.fork();

    grandchild.request_forced_shutdown();
    assert!(!root.shutdown_signal().is_cancelled());
    for scope in [&root, &child, &grandchild, &sibling] {
        assert!(scope.cancellation().is_cancelled());
    }
}

#[test]
fn supervised_fork_keeps_caller_lineage_lookup_and_pinned_config() {
    let mut document = ConfigDocument::new();
    document.insert("value".to_string(), serde_json::json!(1));
    let (root, authority) = Scope::new_root_with_config_source(document);
    let caller = root.fork();
    let effective_before = caller.config();
    root.set_local(&NAME_KEY, "root".to_string());
    caller.set_local(&NAME_KEY, "caller".to_string());
    root.register_service::<u32>(Arc::new(7)).unwrap();
    caller.register_service::<dyn Greeter>(Arc::new(English)).unwrap();

    let supervised = caller
        .fork_supervised(&root)
        .expect("root is a live ancestor of the caller");
    assert_eq!(supervised.parent_id(), Some(caller.id()));
    assert_eq!(
        supervised.lineage().as_ref(),
        &[root.id(), caller.id(), supervised.id()]
    );
    assert_eq!(
        supervised.get_inherited(&NAME_KEY).unwrap(),
        Some("caller".to_string())
    );
    assert_eq!(*supervised.require_service::<u32>().unwrap(), 7);
    assert_eq!(
        supervised.require_service::<dyn Greeter>().unwrap().greet(),
        "hello"
    );

    let mut merged = ConfigDocument::new();
    merged.insert("value".to_string(), serde_json::json!(2));
    authority.replace_initial(&root, merged).unwrap();
    assert_eq!(caller.config().raw_section("value"), Some(&serde_json::json!(2)));
    assert_eq!(
        supervised.config().raw_section("value"),
        Some(&serde_json::json!(1))
    );
    assert!(Arc::ptr_eq(&supervised.config(), &effective_before));
    assert!(Arc::ptr_eq(&supervised.config(), &supervised.fork().config()));
}

#[test]
fn supervised_fork_derives_cancellation_from_lifetime_ancestor() {
    let root = Scope::new_root(empty_config());
    let lifetime = root.fork();
    let caller = lifetime.fork();
    let sibling = lifetime.fork();
    let supervised = caller
        .fork_supervised(&lifetime)
        .expect("lifetime is an ancestor of the caller");
    let supervised_child = supervised.fork();

    caller.cancel();
    assert!(caller.cancellation().is_cancelled());
    assert!(!supervised.cancellation().is_cancelled());
    assert!(!supervised_child.cancellation().is_cancelled());

    assert!(caller.fork_supervised(&caller).is_ok());
    lifetime.cancel();
    assert!(supervised.cancellation().is_cancelled());
    assert!(supervised_child.cancellation().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(sibling.cancellation().is_cancelled());
}

#[test]
fn supervised_fork_rejects_unrelated_or_non_ancestor_lifetime() {
    let root = Scope::new_root(empty_config());
    let caller = root.fork();
    let sibling = root.fork();
    let descendant = caller.fork();
    let other_tree = Scope::new_root(empty_config());

    assert!(caller.fork_supervised(&sibling).is_err());
    assert!(caller.fork_supervised(&descendant).is_err());
    assert!(caller.fork_supervised(&other_tree).is_err());
    assert!(caller.fork_supervised(&root).is_ok());
    assert!(caller.fork_supervised(&caller).is_ok());
}

#[test]
fn pinned_fork_freezes_its_config_view() {
    let mut document = ConfigDocument::new();
    document.insert("value".to_string(), serde_json::json!(1));
    let (root, authority) = Scope::new_root_with_config_source(document);
    let pinned = root.fork_pinned();
    let live = root.fork();

    assert_eq!(pinned.config().version(), 1);
    assert_eq!(pinned.config().raw_section("value"), Some(&serde_json::json!(1)));

    let mut merged = ConfigDocument::new();
    merged.insert("value".to_string(), serde_json::json!(2));
    authority.replace_initial(&root, merged).unwrap();

    assert_eq!(pinned.config().raw_section("value"), Some(&serde_json::json!(1)));
    assert_eq!(live.config().raw_section("value"), Some(&serde_json::json!(2)));
    assert_eq!(
        pinned.fork().config().raw_section("value"),
        Some(&serde_json::json!(1))
    );
}

#[tokio::test]
async fn w09_fork_with_pinned_config_pins_exact_arc_and_inherits_to_descendants() {
    let mut initial = ConfigDocument::new();
    initial.insert("value".to_string(), serde_json::json!(1));
    let (root, authority) = Scope::new_root_with_config_source(initial.clone());
    root.config_store().freeze_startup().unwrap();

    let mut detached_doc = ConfigDocument::new();
    detached_doc.insert("value".to_string(), serde_json::json!(99));
    let snapshot = ConfigSnapshot::detached(detached_doc, 77, 1234);

    let pinned = root.fork_with_pinned_config(Arc::clone(&snapshot));
    let sibling = root.fork();

    assert!(Arc::ptr_eq(&pinned.config(), &snapshot));
    assert_eq!(pinned.parent_id(), Some(root.id()));
    assert!(!pinned.cancellation().is_cancelled());

    // Unrelated root reloads do not replace the pinned snapshot or touch config_store().
    let mut reloaded = initial.clone();
    reloaded.insert("value".to_string(), serde_json::json!(2));
    let outcome = authority.propose_reload(&root, reloaded).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(root.config().version(), 2);
    assert!(Arc::ptr_eq(&pinned.config(), &snapshot));
    assert_eq!(sibling.config().raw_section("value"), Some(&serde_json::json!(2)));
    assert_eq!(pinned.config_store().current().version(), 2);

    // Ordinary and pinned forks, plus supervised forks, inherit the nearest pin by Arc identity.
    let plain_child = pinned.fork();
    let pinned_child = pinned.fork_pinned();
    let supervised_child = pinned.fork_supervised(&root).unwrap();
    assert!(Arc::ptr_eq(&plain_child.config(), &snapshot));
    assert!(Arc::ptr_eq(&pinned_child.config(), &snapshot));
    assert!(Arc::ptr_eq(&supervised_child.config(), &snapshot));

    // Cancellation still derives from the caller's child token hierarchy.
    pinned.cancel();
    assert!(pinned.cancellation().is_cancelled());
    assert!(plain_child.cancellation().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(!sibling.cancellation().is_cancelled());
}
