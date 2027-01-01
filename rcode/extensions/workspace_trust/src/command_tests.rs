//! `/trust` grammar, ingress boundary, outputs, permit counts, and completion tests
//! (`WTR-ACC-04`, `WTR-ACC-05`, WTR side of `WTR-ACC-06`).

use crate::command::PERMISSION_CONTEXT_KEY;
use crate::store::{NAMESPACE, TrustStore};
use crate::test_support::Harness;
use rcode_core::{ConfigDocument, Scope, ScopeFilter};
use rcode_protocol::{
    keys, topics, ActivityStatus, CommandCandidateSource, CommandCompletionContext,
    CommandContext, CommandFeedback, CommandKind, CommandRegistry, CommandTerminal, DataScope,
    PresentationTarget, RegisteredCommand, SharedCommand, ToolRegistry, VirtualFileRegistry,
};
use rcode_workspace_trust_contract::{
    permission_suggestions, PermissionCommandAction, WorkspaceTrustGate,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn context_with_session(id: &str) -> CommandContext {
    CommandContext { session_id: Some(rcode_protocol::SessionId(id.to_string())), extra: serde_json::Map::new() }
}

async fn complete_values(input: &str, action: PermissionCommandAction, granted: BTreeSet<String>) -> Vec<String> {
    let candidates = permission_suggestions(action, &granted)
        .into_iter()
        .map(|s| rcode_protocol::CommandCandidateValue {
            value: s.value,
            label: s.label,
            description: s.description,
        })
        .collect();
    let context = CommandCompletionContext {
        session_id: None,
        sessions: Vec::new(),
        contextual_candidates: BTreeMap::from([(PERMISSION_CONTEXT_KEY.to_string(), candidates)]),
    };
    let specs = vec![crate::command::trust_spec()];
    let result = rcode_protocol::complete_input(input, input.len(), &specs, &context)
        .expect("completion result for context source");
    result.candidates.into_iter().map(|c| c.insert_text).collect()
}

#[test]
fn descriptor_matches_spec_rows_and_command_kind() {
    let spec = crate::command::trust_spec();
    assert_eq!(spec.name, "/trust");
    assert!(spec.aliases.is_empty());
    assert_eq!(spec.grammar.alternatives.len(), 4);

    let alts = &spec.grammar.alternatives;
    assert!(alts[0].arguments.is_empty());
    assert_eq!(alts[1].arguments.len(), 1);
    assert_eq!(alts[2].arguments.len(), 3);
    assert_eq!(alts[3].arguments.len(), 3);
    assert!(matches!(alts[2].arguments[1].kind, rcode_protocol::CommandArgKind::Token));
    assert_eq!(alts[2].arguments[1].candidate_source,
        Some(CommandCandidateSource::Context { key: PERMISSION_CONTEXT_KEY.to_string() }));
    assert_eq!(alts[3].arguments[1].candidate_source,
        Some(CommandCandidateSource::Context { key: PERMISSION_CONTEXT_KEY.to_string() }));
    assert_eq!(alts[2].arguments[2].candidate_source, None);
    assert_eq!(alts[2].arguments[2].cardinality, rcode_protocol::CommandArgCardinality::Optional);

    let (root, _) = Scope::new_root_with_config_source(ConfigDocument::new());
    let command = Arc::new(crate::command::TrustCommand::new(
        crate::store::TrustStore::new(None, root.clone(), Arc::new(|| true)),
        root.clone(),
        Arc::new(|| true),
        None,
        Arc::new(crate::command::TrustFence::default()),
    ));
    assert!(command.completion_sources(&root).is_empty());
    assert_eq!(command.feedback(), CommandFeedback::Direct);
    assert!(matches!(command.terminal(&rcode_protocol::CommandInvocation {
        command_name: "/trust".into(),
        arguments: Vec::new(),
        options: Vec::new(),
    }), CommandTerminal::None));
}

#[tokio::test]
async fn ordinary_shared_command_registration_grammar_and_missing_wtr() {
    let h = Harness::start(true).await;
    let registry = h.root.require_service::<CommandRegistry>().unwrap();
    match registry.get("/trust").expect("/trust registered") {
        RegisteredCommand::Shared(_) => {}
        RegisteredCommand::Caller(_) => panic!("/trust must be a SharedCommand, never Caller"),
    }

    assert_eq!(registry.prepare("/trust").unwrap().kind(), CommandKind::Query);
    assert_eq!(registry.prepare("/trust list").unwrap().kind(), CommandKind::Query);
    assert_eq!(registry.prepare("/trust grant instructions").unwrap().kind(), CommandKind::Action);
    assert_eq!(registry.prepare("/trust revoke config.local.*").unwrap().kind(), CommandKind::Action);

    for bad in [
        "/trust toggle instructions",
        "/trust grant",
        "/trust revoke",
        "/trust grant instructions /tmp extra",
        "/trust list extra",
        "/TRUST list",
    ] {
        assert!(registry.parse(bad).is_err(), "expected parse rejection for {bad}");
    }

    // Token decoding handles quoted paths and braces without raw_span re-tokenizing.
    let inv = registry.parse("/trust grant instructions \"/tmp/a b/{x}\"").unwrap();
    let dir = inv.arguments.iter().find(|a| a.name == "directory").unwrap();
    assert_eq!(dir.value, "/tmp/a b/{x}");

    // WTR adds no model tool, VFS surface, or RPC bridge.
    assert!(h.root.service::<ToolRegistry>().is_none());
    assert!(h.root.service::<VirtualFileRegistry>().is_none());

    // Missing WTR: no /trust registration and no root gate.
    let bare = Scope::new_root(ConfigDocument::new());
    let bare_registry = Arc::new(CommandRegistry::new());
    assert!(bare_registry.get("/trust").is_none());
    assert!(bare_registry.parse("/trust list").is_err());
    assert!(bare.service::<dyn WorkspaceTrustGate>().is_none());
}

#[tokio::test]
async fn context_completion_with_and_without_session_and_missing_wtr() {
    let h = Harness::start(true).await;
    let ws = h.workspace("complete-ws");
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    assert!(gate.load(&ws).await.unwrap().permissions.is_empty());

    // No session / no granted IDs still offers common presets via Context key (not sources).
    let grant_values = complete_values("/trust grant ", PermissionCommandAction::Grant, BTreeSet::new()).await;
    assert!(grant_values.iter().any(|v| v.contains("instructions.*")));
    assert!(grant_values.iter().any(|v| v.contains('*')));

    // After granting, revoke completion reflects currently granted IDs first.
    let out = h.run(&format!("/trust grant instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(!out.is_error, "{}", out.content);
    gate.load(&ws).await.unwrap();
    let granted = gate.snapshot(&ws).permissions;
    assert!(granted.contains("instructions"));
    let suggestions = permission_suggestions(PermissionCommandAction::Revoke, &granted);
    assert_eq!(suggestions[0].value, "instructions");
    assert_eq!(suggestions[0].description, "Currently granted permission");
    let revoke_values = complete_values("/trust revoke ", PermissionCommandAction::Revoke, granted).await;
    assert!(revoke_values.iter().any(|v| v.contains("instructions")));

    // With WTR absent, contextual candidates alone yield no /trust completions.
    let context = CommandCompletionContext {
        session_id: None,
        sessions: Vec::new(),
        contextual_candidates: BTreeMap::from([(
            PERMISSION_CONTEXT_KEY.to_string(),
            vec![rcode_protocol::CommandCandidateValue {
                value: "instructions".into(),
                label: "instructions".into(),
                description: "desc".into(),
            }],
        )]),
    };
    assert!(rcode_protocol::complete_input("/trust grant ", 13, &[], &context).is_none());
}

#[tokio::test]
async fn grant_revoke_bare_list_persistence_and_permit_flow() {
    let h = Harness::start(true).await;
    let ws = h.workspace("project-a");
    let ws_text = ws.to_str().unwrap().to_string();
    let meta = h.add_session("s-live", Some(ws.clone()));
    let ctx = context_with_session("s-live");

    let mut activity_rx = h.activity_receiver();
    let mut msg_rx = h.root.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let mut pres_rx = h.root.event_bus().subscribe(&topics::FRONTEND_PRESENTATION, ScopeFilter::All).unwrap();
    let mut disp_rx = h.root.event_bus().subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All).unwrap();

    // Bare before any record is write-free and shows path, version, summary(), sorted IDs, diagnostics.
    let bare0 = h.run("/trust", ctx.clone()).await.unwrap();
    assert!(!bare0.is_error);
    assert_eq!(bare0.presentation.as_ref().unwrap().target, PresentationTarget::Popup);
    assert!(bare0.content.contains(&ws_text));
    assert!(bare0.content.contains("none"));
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    let list0 = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(!list0.is_error);
    assert_eq!(list0.presentation.as_ref().unwrap().target, PresentationTarget::Popup);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Omitted directory resolves from live session directory; grant Action consumes exactly 1 permit.
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    let out = h.run("/trust grant config.local.*", ctx.clone()).await.unwrap();
    assert!(!out.is_error, "{}", out.content);
    assert_eq!(out.presentation.as_ref().unwrap().target, PresentationTarget::Message);

    let mut acts = activity_rx.drain_observer_snapshot().unwrap();
    assert_eq!(acts.len(), 1, "exactly one activity.completed for admitted Action");
    let act = &acts.remove(0).payload;
    assert_eq!(act.kind, "workspace_trust.manage");
    assert_eq!(act.status, ActivityStatus::Succeeded);
    assert_eq!(act.session_id.as_ref(), Some(&meta.session_id));
    assert!(msg_rx.drain_observer_snapshot().unwrap().is_empty(), "WTR emits no operation.message");
    assert!(pres_rx.drain_observer_snapshot().unwrap().is_empty(), "WTR emits no frontend.presentation");
    assert!(disp_rx.drain_observer_snapshot().unwrap().is_empty(), "WTR emits no output display broadcast");

    // Persisted Local record shape, namespace and key.
    let entries = h.data_store.local_entries(NAMESPACE);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, TrustStore::canonical_key(&ws).unwrap());
    let value = &entries[0].1;
    let obj = value.as_object().unwrap();
    assert_eq!(obj.len(), 3);
    assert_eq!(obj["path"], Value::String(ws_text.clone()));
    assert_eq!(obj["permission_version"], json!(1));
    let saved_ids: Vec<&str> = obj["permissions"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    assert_eq!(saved_ids, vec![
        "config.local", "config.local.execute", "config.local.mcp", "config.local.skills",
    ]);
    assert!(h.data_store.scopes_seen.lock().unwrap().iter().all(|s| *s == DataScope::Local));
    assert_eq!(h.data_store.removes.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(h.data_store.clears.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Gate snapshot sees the published grants.
    let snap = gate.snapshot(&ws);
    assert_eq!(snap.permissions.len(), 4);
    assert!(snap.is_granted("config.local.execute"));

    // Membership no-op grant skips write and still emits at most one completion.
    h.data_store.reset_counters();
    let noop = h.run("/trust grant config.local.*", ctx.clone()).await.unwrap();
    assert!(!noop.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0, "no-op skips CAS write");
    let acts = activity_rx.drain_observer_snapshot().unwrap();
    assert_eq!(acts.len(), 1);
    assert_eq!(acts[0].payload.status, ActivityStatus::NoOp);

    // Last revoke persists permissions: [] and never removes/clears the record.
    h.data_store.reset_counters();
    let revoked = h.run(&format!("/trust revoke config.local.* \"{}\"", ws_text), ctx.clone()).await.unwrap();
    assert!(!revoked.is_error, "{}", revoked.content);
    let entries = h.data_store.local_entries(NAMESPACE);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1["permissions"], json!([]));
    assert_eq!(h.data_store.removes.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(h.data_store.clears.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(gate.snapshot(&ws).permissions.is_empty());

    // list is write-free, sorted by path and uncapped; bare reports updated state.
    h.data_store.reset_counters();
    let other = h.workspace("project-b");
    h.run(&format!("/trust grant instructions \"{}\"", other.display()), ctx.clone()).await.unwrap();
    h.data_store.reset_counters();
    let listed = h.run("/trust list", ctx.clone()).await.unwrap();
    assert!(!listed.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0, "list never writes");
    let a_pos = listed.content.find(&ws_text).unwrap();
    let b_pos = listed.content.find(other.to_str().unwrap()).unwrap();
    assert!(a_pos < b_pos, "list sorted ascending by path");
    assert!(listed.content.contains("current"));
}

#[tokio::test]
async fn directory_rules_never_fallback_or_attach_and_extra_never_authorizes() {
    let h = Harness::start(true).await;
    let parent = h.workspace("parent");
    let child = h.workspace("parent/child");
    let outside = h.workspace("outside");

    // Live session A has cwd = parent, while explicit/relative targets may point elsewhere.
    let session_cwd = parent.clone();
    h.add_session("s-a", Some(session_cwd.clone()));
    let meta_missing = SessionMetaLite::meta("s-not-live", Some(parent.clone()));

    // 1. Omitted directory with session_id=None fails with zero writes and no cwd fallback (even with extra hints).
    h.data_store.reset_counters();
    let mut spoofed_extra = serde_json::Map::new();
    spoofed_extra.insert("cwd".to_string(), json!(parent.to_str().unwrap()));
    spoofed_extra.insert("directory".to_string(), json!(parent.to_str().unwrap()));
    spoofed_extra.insert("source_id".to_string(), json!("trusted-user"));
    let out = h.run("/trust grant instructions", CommandContext { session_id: None, extra: spoofed_extra.clone() }).await.unwrap();
    assert!(out.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 2. Non-live session_id fails without attach_session; live session without directory fails too.
    let out = h.run("/trust grant instructions", CommandContext { session_id: Some(meta_missing.session_id.clone()), extra: spoofed_extra.clone() }).await.unwrap();
    assert!(out.is_error);
    assert_eq!(h.sessions.attach_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    h.add_session("s-nodir", None);
    let out = h.run("/trust revoke instructions", context_with_session("s-nodir")).await.unwrap();
    assert!(out.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 3. Explicit relative directory uses live session cwd (parent) -> canonical child, NOT session cwd itself.
    let rel = h.run("/trust grant instructions child", context_with_session("s-a")).await.unwrap();
    assert!(!rel.is_error, "{}", rel.content);
    assert!(h.root.service::<dyn WorkspaceTrustGate>().unwrap().snapshot(&child).is_granted("instructions"));
    assert!(!h.root.service::<dyn WorkspaceTrustGate>().unwrap().snapshot(&session_cwd).is_granted("instructions"));

    // 4. Explicit relative directory with non-live session falls back to captured base cwd seam.
    let rel_base = h.workspace("rel-base");
    let out = h.run("/trust grant instructions rel-base", CommandContext::default()).await.unwrap();
    assert!(!out.is_error, "{}", out.content);
    assert!(h.root.service::<dyn WorkspaceTrustGate>().unwrap().snapshot(&rel_base).is_granted("instructions"));

    // 5. Explicit nonexistent directory or a regular file fails without writes.
    h.data_store.reset_counters();
    let file_path = h.base_dir.join("not-a-dir.txt");
    std::fs::write(&file_path, b"x").unwrap();
    for target in ["missing-dir-xyz".to_string(), file_path.to_str().unwrap().to_string()] {
        let out = h.run(&format!("/trust grant instructions \"{target}\""), context_with_session("s-a")).await.unwrap();
        assert!(out.is_error);
    }
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(h.sessions.attach_calls.load(std::sync::atomic::Ordering::SeqCst) == 0);

    // 6. session_id=None with explicit directory is a sessionless action: root envelope + session_id None.
    let mut act_rx = h.activity_receiver();
    let out = h.run(&format!("/trust grant config.shared \"{}\"", outside.display()), CommandContext::default()).await.unwrap();
    assert!(!out.is_error);
    let acts = act_rx.drain_observer_snapshot().unwrap();
    assert_eq!(acts.len(), 1);
    assert_eq!(acts[0].scope_id, h.root.id());
    assert_eq!(acts[0].payload.session_id, None);
}

struct SessionMetaLite;
impl SessionMetaLite {
    fn meta(id: &str, directory: Option<std::path::PathBuf>) -> rcode_protocol::SessionMeta {
        rcode_protocol::SessionMeta {
            session_id: rcode_protocol::SessionId(id.into()),
            title: None,
            directory,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }
}

#[tokio::test]
async fn permit_counts_for_queries_and_actions_and_session_scope() {
    let h = Harness::start(true).await;
    let ws = h.workspace("permit-ws");
    let ws_s = ws.to_str().unwrap();
    let meta = h.add_session("s-perm", Some(ws.clone()));
    let mut rx = h.activity_receiver();
    let registry = h.root.require_service::<CommandRegistry>().unwrap();

    // Standalone Queries receive no completion permit and emit no activity.completed.
    // Bare /trust uses the live session directory selector; /trust list needs no session.
    for line in ["/trust", "/trust list"] {
        let prepared = registry.prepare(line).unwrap();
        let out = registry
            .execute(&h.root, None, &context_with_session("s-perm"), prepared)
            .await
            .unwrap();
        assert!(!out.is_error);
    }
    // Even a non-owner nested context passed to a Query emits nothing.
    let prepared = registry.prepare("/trust list").unwrap();
    registry
        .execute(&h.root, Some(h.operation().nested()), &CommandContext::default(), prepared)
        .await
        .unwrap();
    assert!(rx.drain_observer_snapshot().unwrap().is_empty());

    // Protocol rejects an Action without an operation context before the handler; WTR mints none.
    let prepared = registry.prepare("/trust grant instructions").unwrap();
    assert!(registry
        .execute(&h.root, None, &context_with_session("s-perm"), prepared)
        .await
        .is_err());
    assert!(rx.drain_observer_snapshot().unwrap().is_empty());

    // Admitted Action on the matching live Session Scope publishes on that exact scope.
    let session_scope = h.root.fork();
    session_scope.set_local(&keys::SESSION_META, meta.clone());
    let prepared = registry.prepare(&format!("/trust revoke instructions \"{ws_s}\"")).unwrap();
    registry
        .execute(&session_scope, Some(h.operation()), &context_with_session("s-perm"), prepared)
        .await
        .unwrap();
    let events = rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].scope_id, session_scope.id());
    assert_eq!(events[0].payload.session_id.as_ref(), Some(&meta.session_id));
    assert_eq!(events[0].payload.kind, "workspace_trust.manage");
}

#[tokio::test]
async fn invalid_patterns_and_future_or_corrupt_records_fail_closed() {
    let h = Harness::start(true).await;
    let ws = h.workspace("future-ws");
    let ws_text = ws.to_str().unwrap().to_string();
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    let mut rx = h.activity_receiver();

    for bad_pattern in ["*.skills", "config..x", "config.s*", "bogus.perm"] {
        h.data_store.reset_counters();
        let out = h.run(&format!("/trust grant \"{bad_pattern}\" \"{ws_text}\""), CommandContext::default()).await.unwrap();
        assert!(out.is_error, "expected invalid pattern error for {bad_pattern}");
        assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0, "no CAS on invalid pattern");
        let acts = rx.drain_observer_snapshot().unwrap();
        assert_eq!(acts.len(), 1);
        assert_eq!(acts[0].payload.status, ActivityStatus::Failed);
    }
    assert!(gate.load(&ws).await.unwrap().permissions.is_empty());

    // Future record: list labels it unsupported version and neither grant nor revoke overwrites it.
    let key = TrustStore::canonical_key(&ws).unwrap();
    let future = json!({"path": ws_text, "permission_version": 999, "permissions": []});
    h.data_store.seed_local(NAMESPACE, &key, future.clone());
    h.data_store.reset_counters();
    let listed = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(!listed.is_error);
    assert!(listed.content.contains("unsupported version"));
    assert!(listed.content.contains(&ws_text));
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0, "list never migrates Future/any rows");

    for cmd in [format!("/trust grant instructions \"{ws_text}\""), format!("/trust revoke instructions \"{ws_text}\"")] {
        let out = h.run(&cmd, CommandContext::default()).await.unwrap();
        assert!(out.is_error);
    }
    assert_eq!(h.data_store.local_entries(NAMESPACE)[0].1, future);
    assert!(gate.load(&ws).await.is_err(), "Future load returns Err without caching verified grants");
    assert!(gate.snapshot(&ws).permissions.is_empty());

    // Corrupt record: list labels invalid record, bare surfaces diagnostics, writes never overwrite.
    let ws2 = h.workspace("corrupt-ws");
    let key2 = TrustStore::canonical_key(&ws2).unwrap();
    h.data_store.seed_local(NAMESPACE, &key2, json!({
        "path": ws2.to_str().unwrap(), "permission_version": 1, "permissions": ["*"]
    }));
    let listed = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(listed.content.contains("invalid record"));
    h.data_store.reset_counters();
    h.add_session("s-corrupt", Some(ws2.clone()));
    let bare = h.run("/trust", context_with_session("s-corrupt")).await.unwrap();
    assert!(bare.content.contains("invalid record"));
    let grant = h.run(&format!("/trust grant instructions \"{}\"", ws2.display()), CommandContext::default()).await.unwrap();
    assert!(grant.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn master_enabled_hot_switch_blocks_grant_but_allows_list_revoke_without_replay() {
    let h = Harness::start(true).await;
    let ws = h.workspace("hot-ws");
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();

    h.run(&format!("/trust grant instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(gate.load(&ws).await.unwrap().is_granted("instructions"));

    // Switch master off through validated config reload (default when omitted is true).
    let mut doc = ConfigDocument::new();
    doc.insert("workspace_trust".to_string(), json!({"enabled": false}));
    h.authority.propose_reload(&h.root, doc).await.expect("valid enabled=false reload");
    assert!(!crate::config::master_enabled(&h.root));
    assert!(gate.snapshot(&ws).permissions.is_empty(), "master off empties snapshot");

    h.data_store.reset_counters();
    let refused = h.run(&format!("/trust grant config.local \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(refused.is_error, "m=false blocks grant");
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    let listed = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(!listed.is_error, "m=false allows list");
    assert!(listed.content.contains(&ws.to_str().unwrap().to_string()));

    // Revoke while off still works, and later re-enable never replays that revocation away.
    let rev = h.run(&format!("/trust revoke instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(!rev.is_error, "m=false allows revoke: {}", rev.content);
    assert!(gate.load(&ws).await.unwrap().permissions.is_empty(), "load under m=false is empty");

    let mut on_doc = ConfigDocument::new();
    on_doc.insert("workspace_trust".to_string(), json!({"enabled": true}));
    h.authority.propose_reload(&h.root, on_doc).await.expect("re-enable reload");
    assert!(crate::config::master_enabled(&h.root));
    let loaded = gate.load(&ws).await.unwrap();
    assert!(!loaded.is_granted("instructions"), "revocation during m=false is never replayed");
}
