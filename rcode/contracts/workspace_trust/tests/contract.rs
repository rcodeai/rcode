use rcode_core::{CoreError, DeliveryMode};
use rcode_workspace_trust_contract::{
    builtin_permission_catalog, expand_permission_pattern, migrate_permissions,
    permission_suggestions, topics, PermissionCatalog, PermissionCommandAction,
    PermissionDefinition, WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustRecord,
    WorkspaceTrustSnapshot, CURRENT_PERMISSIONS, PERMISSION_CONFIG_LOCAL,
    PERMISSION_CONFIG_LOCAL_EXECUTE, PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_LOCAL_SKILLS,
    PERMISSION_CONFIG_SHARED, PERMISSION_CONFIG_SHARED_EXECUTE, PERMISSION_CONFIG_SHARED_MCP,
    PERMISSION_CONFIG_SHARED_SKILLS, PERMISSION_INSTRUCTIONS, PERMISSION_INSTRUCTIONS_REFERENCE,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn def(id: &str, introduced: u64, retired: Option<u64>, grant_if: Option<&str>) -> PermissionDefinition {
    PermissionDefinition {
        id: id.to_string(),
        introduced_in: introduced,
        retired_in: retired,
        grant_if: grant_if.map(str::to_string),
    }
}

fn record(version: u64, ids: &[&str]) -> WorkspaceTrustRecord {
    WorkspaceTrustRecord { permission_version: version, permissions: set(ids) }
}

#[test]
fn wtc_acc01_constants_snapshot_and_topic() {
    assert_eq!(
        CURRENT_PERMISSIONS,
        [
            PERMISSION_INSTRUCTIONS,
            PERMISSION_INSTRUCTIONS_REFERENCE,
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_SKILLS,
            PERMISSION_CONFIG_SHARED_MCP,
            PERMISSION_CONFIG_SHARED_EXECUTE,
            PERMISSION_CONFIG_LOCAL,
            PERMISSION_CONFIG_LOCAL_SKILLS,
            PERMISSION_CONFIG_LOCAL_MCP,
            PERMISSION_CONFIG_LOCAL_EXECUTE,
        ]
    );
    let uncached = WorkspaceTrustSnapshot {
        generation: 0,
        permission_version: 1,
        permissions: BTreeSet::new(),
        revocation_generations: BTreeMap::new(),
        revocations_known: false,
    };
    assert_eq!(uncached.summary(), "none");
    assert!(!uncached.revocations_known);
    assert!(!uncached.is_granted(PERMISSION_CONFIG_SHARED));
    assert!(!uncached.is_granted("config")); // exact membership only

    let partial = WorkspaceTrustSnapshot {
        generation: 2,
        permission_version: 1,
        permissions: set(&[PERMISSION_CONFIG_LOCAL, PERMISSION_CONFIG_SHARED]),
        revocation_generations: BTreeMap::from([(PERMISSION_CONFIG_SHARED.to_string(), 2)]),
        revocations_known: true,
    };
    assert!(partial.revocations_known);
    assert_eq!(
        partial.revocation_generations.get(PERMISSION_CONFIG_SHARED).copied(),
        Some(2)
    );
    // Absent keys mean baseline stamp 0 when revocations_known == true.
    assert_eq!(
        partial.revocation_generations.get(PERMISSION_CONFIG_LOCAL).copied().unwrap_or(0),
        0
    );
    assert!(partial.is_granted("config.shared"));
    assert!(!partial.is_granted("config.shared.skills"));
    assert_eq!(partial.summary(), "config.local, config.shared");

    let all = WorkspaceTrustSnapshot {
        generation: 3,
        permission_version: 1,
        permissions: CURRENT_PERMISSIONS.iter().map(|s| (*s).to_string()).collect(),
        revocation_generations: BTreeMap::new(),
        revocations_known: true,
    };
    assert_eq!(all.summary(), "all");

    assert_eq!(topics::WORKSPACE_TRUST_CHANGED.name(), "workspace_trust.changed");
    assert_eq!(topics::WORKSPACE_TRUST_CHANGED.delivery(), DeliveryMode::Broadcast);
}

struct StubGate;

impl WorkspaceTrustGate for StubGate {
    fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
        WorkspaceTrustSnapshot {
            generation: 0,
            permission_version: 0,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::new(),
            revocations_known: false,
        }
    }

    fn load<'a>(&'a self, _w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async { Ok(self.snapshot(Path::new("/")) ) })
    }
}

#[test]
fn wtc_acc01_gate_bounds() {
    fn assert_gate<T: WorkspaceTrustGate>() {}
    assert_gate::<StubGate>();
    let gate: &dyn WorkspaceTrustGate = &StubGate;
    let path = PathBuf::from("/workspace");
    assert_eq!(gate.snapshot(&path).generation, 0);
    let fut = gate.load(&path);
    drop(fut);
}

#[test]
fn gate3_wtc_snapshot_stamps_are_plain_in_memory_and_summary_ignores_them() {
    let mut stamps = BTreeMap::new();
    stamps.insert(PERMISSION_CONFIG_SHARED.to_string(), 9);
    let stamped = WorkspaceTrustSnapshot {
        generation: 12,
        permission_version: 1,
        permissions: set(&[PERMISSION_CONFIG_SHARED]),
        revocation_generations: stamps.clone(),
        revocations_known: true,
    };
    let unknown = WorkspaceTrustSnapshot {
        revocations_known: false,
        ..stamped.clone()
    };
    assert_eq!(stamped.summary(), "config.shared");
    assert_eq!(unknown.summary(), stamped.summary());
    assert!(stamped.is_granted(PERMISSION_CONFIG_SHARED));
    assert_ne!(stamped, unknown, "PartialEq/Eq include revocations_known");
    assert_eq!(
        stamped.revocation_generations.get(PERMISSION_CONFIG_LOCAL).copied().unwrap_or(0),
        0
    );
    assert_eq!(stamps.len(), 1, "DTO construction leaves plain BTreeMap usable");
}

#[test]
fn wtc_acc02_wildcard_sets_and_invalid() {
    assert_eq!(expand_permission_pattern("*").unwrap(), set(&CURRENT_PERMISSIONS));
    assert_eq!(expand_permission_pattern("*").unwrap().len(), 10);
    assert_eq!(expand_permission_pattern("config.*").unwrap().len(), 8);
    assert!(!expand_permission_pattern("config.*").unwrap().contains("config"));
    assert_eq!(
        expand_permission_pattern("config.local.*").unwrap(),
        set(&["config.local", "config.local.skills", "config.local.mcp", "config.local.execute"])
    );
    assert_eq!(
        expand_permission_pattern("config.shared.*").unwrap(),
        set(&["config.shared", "config.shared.skills", "config.shared.mcp", "config.shared.execute"])
    );
    assert_eq!(
        expand_permission_pattern("instructions.*").unwrap(),
        set(&["instructions", "instructions.reference"])
    );
    assert_eq!(
        expand_permission_pattern("instructions").unwrap(),
        set(&["instructions"])
    );
    assert_eq!(
        expand_permission_pattern("config.local").unwrap(),
        set(&["config.local"])
    );
    assert_eq!(
        expand_permission_pattern("config.*.skills").unwrap(),
        set(&["config.shared.skills", "config.local.skills"])
    );
    assert_eq!(
        expand_permission_pattern("config.*.mcp").unwrap(),
        set(&["config.shared.mcp", "config.local.mcp"])
    );

    for bad in [
        "",
        "*.skills",
        "config.s*",
        "config..skills",
        "config:",
        "config:s",
        "config: any",
        "a b",
        "config.*.skills.*",
        "foo.*",
        "unknown.permission",
        "config.unknown",
        "config.*|instructions",
        "config.(shared)",
        "Config.*",
        "1config.*",
        "*.*",
    ] {
        assert!(expand_permission_pattern(bad).is_err(), "expected error for {bad}");
        assert!(matches!(expand_permission_pattern(bad), Err(CoreError::Config(_))));
    }
}

#[test]
fn wtc_acc03_suggestions_order_and_dedup() {
    let grant = permission_suggestions(PermissionCommandAction::Grant, &BTreeSet::new());
    let expected_presets = [
        "instructions.*",
        "instructions",
        "instructions.reference",
        "config.shared.*",
        "config.local.*",
        "config.*.skills",
        "config.*.mcp",
        "config.*.execute",
        "config.*",
        "*",
    ];
    assert_eq!(grant.len(), 18);
    for (item, preset) in grant.iter().zip(expected_presets) {
        assert_eq!(item.value, preset);
        assert_eq!(item.label, preset);
        assert!(!item.description.is_empty());
    }
    for item in &grant[10..] {
        assert!(CURRENT_PERMISSIONS.contains(&item.value.as_str()));
    }
    let mut values: BTreeSet<&str> = grant.iter().map(|s| s.value.as_str()).collect();
    assert_eq!(values.len(), grant.len());
    for id in CURRENT_PERMISSIONS {
        assert!(values.remove(id));
    }

    let granted = set(&["instructions.reference", "config.local", "unknown.id"]);
    let revoke = permission_suggestions(PermissionCommandAction::Revoke, &granted);
    assert_eq!(revoke[0].value, "config.local");
    assert_eq!(revoke[1].value, "instructions.reference");
    assert_eq!(revoke[0].description, "Currently granted permission");
    assert_eq!(revoke[1].description, "Currently granted permission");
    let all_values: BTreeSet<&str> = revoke.iter().map(|s| s.value.as_str()).collect();
    assert_eq!(all_values.len(), revoke.len());
    assert_eq!(revoke.iter().filter(|s| s.value == "instructions.reference").count(), 1);
}

#[test]
fn wtc_acc04_catalog_validation_and_active_ids() {
    let catalog = PermissionCatalog::new(
        3,
        vec![def("a", 1, Some(2), None), def("a.b", 2, None, Some("a")), def("c", 3, None, None)],
    )
    .unwrap();
    assert_eq!(catalog.current_version(), 3);
    assert!(catalog.definition("missing").is_none());
    assert_eq!(catalog.definition("a.b").unwrap().introduced_in, 2);
    assert_eq!(catalog.active_ids(0), BTreeSet::new());
    assert_eq!(catalog.active_ids(4), BTreeSet::new());
    assert_eq!(catalog.active_ids(1), set(&["a"]));
    assert_eq!(catalog.active_ids(2), set(&["a.b"]));
    assert_eq!(catalog.active_ids(3), set(&["a.b", "c"]));

    let builtin = builtin_permission_catalog();
    assert_eq!(builtin.current_version(), 1);
    assert_eq!(builtin.active_ids(1).len(), 10);
    assert_eq!(builtin.active_ids(2).len(), 0);

    let bad_catalogs: Vec<(u64, Vec<PermissionDefinition>)> = vec![
        (0, vec![def("a", 1, None, None)]),
        (2, vec![def("A", 1, None, None)]),
        (2, vec![def("a.*", 1, None, None)]),
        (2, vec![def("1a", 1, None, None)]),
        (2, vec![def("a..b", 1, None, None)]),
        (2, vec![def("a", 1, None, None), def("a", 2, None, None)]),
        (2, vec![def("a", 0, None, None)]),
        (2, vec![def("a", 3, None, None)]),
        (3, vec![def("a", 1, Some(1), None)]),
        (3, vec![def("a", 1, Some(4), None)]),
        (2, vec![def("a", 1, None, Some("a"))]), // grant_if requires introduced_in > 1
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("unknown"))]),
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("a & *"))]),
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("!a"))]),
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("f(a)"))]),
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("(a"))]),
        (2, vec![def("a", 1, None, None), def("b", 2, None, Some("a:anyx"))]),
    ];
    for (version, defs) in bad_catalogs {
        assert!(PermissionCatalog::new(version, defs).is_err());
    }
}

#[test]
fn wtc_acc05_quantifiers_groups_precedence_and_order() {
    // Bare :all and :any use active_ids(v); dot groups include self + descendants and are non-vacuous.
    let catalog = PermissionCatalog::new(
        2,
        vec![
            def("g", 1, None, None),
            def("g.one", 1, None, None),
            def("other", 1, None, None),
            def("bare_all", 2, None, Some(":all")),
            def("bare_any", 2, None, Some(":any")),
            def("g_all", 2, None, Some("g:all")),
            def("g_any", 2, None, Some("g:any")),
            def("empty_all", 2, None, Some("missing.group:all")),
            def("empty_any", 2, None, Some("missing.group:any")),
            def("prec", 2, None, Some("g.one | other & other")),
            def("paren", 2, None, Some("(g.one | other) & g.one")),
        ],
    )
    .unwrap();

    let with_group = migrate_permissions(&record(1, &["g", "g.one"]), &catalog).unwrap();
    assert_eq!(
        with_group.permissions,
        set(&["g", "g.one", "bare_any", "g_all", "g_any", "paren", "prec"])
    );
    assert!(!with_group.permissions.contains("bare_all"));
    assert!(!with_group.permissions.contains("empty_all"));
    assert!(!with_group.permissions.contains("empty_any"));

    // Empty S_1: non-vacuous quantifiers never grant on empty snapshot, and bare IDs false.
    let empty = migrate_permissions(&record(1, &[]), &catalog).unwrap();
    assert_eq!(empty.permissions, BTreeSet::new());

    // Precedence: `&` binds tighter than `|`, so "g.one | other & other" = false | (true & true) = true.
    // Parens: "(g.one | other) & g.one" = (false | true) & false = false.
    let only_other = migrate_permissions(&record(1, &["other"]), &catalog).unwrap();
    assert!(only_other.permissions.contains("bare_any"));
    assert!(!only_other.permissions.contains("bare_all"));
    assert!(!only_other.permissions.contains("g_any"));
    assert!(only_other.permissions.contains("prec"));
    assert!(!only_other.permissions.contains("paren"));
}

#[test]
fn wtc_acc05_shuffled_catalog_order_same_migration() {
    let defs = vec![
        def("base", 1, None, None),
        def("x", 2, None, Some("base | base")),
        def("y", 2, None, Some("x")), // same-step isolation: x added at v=2 does not trigger y at v=2
        def("z", 3, None, Some("y")), // at v=3 from snapshot S_2: x present, y absent unless carried
    ];
    let mut reversed = defs.clone();
    reversed.reverse();
    let c1 = PermissionCatalog::new(3, defs).unwrap();
    let c2 = PermissionCatalog::new(3, reversed).unwrap();
    let r1 = migrate_permissions(&record(1, &["base"]), &c1).unwrap();
    let r2 = migrate_permissions(&record(1, &["base"]), &c2).unwrap();
    assert_eq!(r1, r2);
    // At step 1->2: x granted from base; y's rule "x" reads S_1={base} so y NOT granted.
    // At step 2->3: snapshot S_2={base, x} so y is carried forward? y is active at 3 and in S_2 only if granted.
    // y was never granted at step 1->2, and y is not newly introduced at v+1=3, so y never auto-grants!
    assert_eq!(r1.permissions, set(&["base", "x"]));
}

#[test]
fn wtc_acc05_migration_retirement_non_replay_and_immutability() {
    let catalog = PermissionCatalog::new(
        3,
        vec![
            def("legacy", 1, Some(2), None),
            def("keep", 1, None, None),
            def("never", 1, None, None),
            def("auto", 2, None, Some("keep")),
            def("chained", 2, None, Some("auto")), // cannot see same-step auto grant
        ],
    )
    .unwrap();

    let input = record(1, &["legacy", "keep"]);
    let original = input.clone();
    let out = migrate_permissions(&input, &catalog).unwrap();
    assert_eq!(input, original);
    assert_eq!(out.permission_version, 3);
    assert_eq!(out.permissions, set(&["keep", "auto"]));

    // Explicit None grant_if never auto-grants even though "never" existed in v1 and is active later.
    let partial = migrate_permissions(&record(1, &["keep"]), &catalog).unwrap();
    assert!(!partial.permissions.contains("never"));
    assert!(!partial.permissions.contains("chained"));

    // Current-version revoke is unchanged and never replayed.
    let revoked = record(3, &["keep"]);
    let migrated_current = migrate_permissions(&revoked, &catalog).unwrap();
    assert_eq!(migrated_current, revoked);

    // Errors preserve input and report exact variants.
    for bad_version in [0, 4] {
        let bad = record(bad_version, &["keep"]);
        let snapshot = bad.clone();
        match migrate_permissions(&bad, &catalog) {
            Err(CoreError::External { extension, message }) => {
                assert_eq!(extension, "workspace_trust");
                assert_eq!(message, "unsupported workspace trust permission version");
            }
            other => panic!("unexpected result: {other:?}"),
        }
        assert_eq!(bad, snapshot);
    }

    for bad_ids in [
        record(1, &["unknown"]),
        record(1, &["*"]),
        record(1, &["config.*"]),
        record(2, &["legacy"]), // retired at v=2
    ] {
        let before = bad_ids.clone();
        assert!(migrate_permissions(&bad_ids, &catalog).is_err());
        assert_eq!(bad_ids, before);
    }
}

#[test]
fn wtc_acc05_three_step_same_step_isolation() {
    // Rule a introduced at 2 granted by seed; rule b introduced at 2 requires a -> must NOT fire at step 1->2.
    // At step 2->3, a is already active (not newly introduced at 3), so b still doesn't fire at 3 unless rule re-evaluated only for newly introduced.
    let catalog = PermissionCatalog::new(
        3,
        vec![
            def("seed", 1, None, None),
            def("a", 2, None, Some("seed")),
            def("b", 2, None, Some("a")),
        ],
    )
    .unwrap();
    let out = migrate_permissions(&record(1, &["seed"]), &catalog).unwrap();
    assert_eq!(out.permissions, set(&["seed", "a"]));
}
