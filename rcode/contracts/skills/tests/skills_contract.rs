use rcode_core::{
    BoxFuture, CoreError, CoreResult, DeliveryMode, HookErrorPolicy, HookOutcome, Scope,
};
use rcode_protocol::{
    keys as protocol_keys, AgentContextState, AgentId, ContextMode, SessionId,
};
use rcode_skills_contract::{
    hooks, keys, topics, SkillActivation, SkillActivationOrigin, SkillActivationService,
    SkillActivations, SkillActivateHookPayload, SkillActivatedEvent, SkillCatalogSnapshot,
    SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillMetadata,
    SkillOmissionDiagnostic, SkillOmissionReason, SkillRegistration, SkillRegistry,
    SkillResourceKind, SkillRevokedEvent, SkillScopePolicy, SkillSourceId, SkillSourceKind,
    SkillSourceRef, SkillTrustGate, SkillTrustState, SkillVersion, SkillVisibility,
    SkillLiveGate, SkillsCatalogUpdatedEvent,
};
use std::collections::{BTreeMap, BTreeSet};
use std::future::{pending, ready, Future};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};

fn block_on<F: Future>(future: F) -> F::Output {
    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = TaskContext::from_waker(&waker);
    let mut future = Box::pin(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => {}
        }
    }
}

fn scope() -> Scope {
    Scope::new_root(Default::default())
}

fn sid(raw: &str) -> SkillSourceId {
    SkillSourceId::new(raw).unwrap()
}

fn kid(raw: &str) -> SkillId {
    SkillId::new(raw).unwrap()
}

fn ver(raw: &str) -> SkillVersion {
    SkillVersion::new(raw).unwrap()
}

fn source(raw: &str, trusted_origin: bool) -> SkillSourceRef {
    SkillSourceRef {
        source_id: sid(raw),
        kind: SkillSourceKind::Inline,
        trusted_origin,
        origin_label: Some(format!("label-{raw}")),
        workspace: None,
    }
}

fn metadata(id: &str, source_id: &str, trusted: bool, version: &str) -> SkillMetadata {
    SkillMetadata {
        id: kid(id),
        source: source(source_id, trusted),
        version: ver(version),
        name: format!("Name {id}"),
        description: format!("Description {id}"),
        tags: vec!["tag".to_string()],
        when_to_use: None,
        allowed_tools: None,
        metadata: BTreeMap::new(),
        has_resources: false,
        enabled: true,
        visibility: SkillVisibility::Listed,
    }
}

fn activation(
    id: &str,
    source_id: &str,
    version: &str,
    generation: u64,
    origin: SkillActivationOrigin,
    activated_at_ms: u64,
) -> SkillActivation {
    SkillActivation {
        id: kid(id),
        source_id: sid(source_id),
        version: ver(version),
        generation,
        origin,
        activated_at_ms,
    }
}

#[derive(Default)]
struct MockGate {
    states: Mutex<BTreeMap<SkillSourceId, SkillTrustState>>,
    fail: AtomicBool,
    calls: AtomicUsize,
}

impl MockGate {
    fn new() -> Self {
        Self::default()
    }

    fn set(&self, source_id: &str, state: SkillTrustState) {
        self.states.lock().unwrap().insert(sid(source_id), state);
    }

    fn fail(&self) {
        self.fail.store(true, Ordering::SeqCst);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl SkillTrustGate for MockGate {
    fn check(&self, _scope: &Scope, source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "test-gate".to_string(),
                message: "gate unavailable".to_string(),
            });
        }
        Ok(self
            .states
            .lock()
            .unwrap()
            .get(&source.source_id)
            .copied()
            .unwrap_or(SkillTrustState::Trusted))
    }
}

struct TestProvider {
    content: String,
    media_type: &'static str,
    version_override: Option<SkillVersion>,
}

impl TestProvider {
    fn new(content: &str) -> Self {
        Self {
            content: content.to_string(),
            media_type: "text/markdown",
            version_override: None,
        }
    }

    fn with_wrong_version(mut self) -> Self {
        self.version_override = Some(ver("stale-version-token"));
        self
    }
}

impl SkillContentProvider for TestProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let (text, media_type) = match resource {
            SkillResourceKind::Meta => (
                format!("{{\"id\":\"{}\"}}", entry.id.as_str()),
                "application/json",
            ),
            SkillResourceKind::Body => (self.content.clone(), self.media_type),
        };
        let version = self
            .version_override
            .clone()
            .unwrap_or_else(|| entry.version.clone());
        Box::pin(ready::<CoreResult<Option<SkillContent>>>(Ok(Some(
            SkillContent {
                text,
                version,
                media_type,
            },
        ))))
    }
}

struct CancelledProvider;

impl SkillContentProvider for CancelledProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        _entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        Box::pin(ready::<CoreResult<Option<SkillContent>>>(Err(
            CoreError::Cancelled,
        )))
    }
}

struct UnregisteringProvider {
    registry: Arc<SkillRegistry>,
    registration: SkillRegistration,
    content: String,
}

impl SkillContentProvider for UnregisteringProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let registry = Arc::clone(&self.registry);
        let registration = self.registration.clone();
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(async move {
            let _ = registry.unregister_source(&registration);
            Ok::<Option<SkillContent>, CoreError>(Some(SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            }))
        })
    }
}
struct ReplacingProvider {
    registry: Arc<SkillRegistry>,
    registration: SkillRegistration,
}

impl SkillContentProvider for ReplacingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let registry = Arc::clone(&self.registry);
        let registration = self.registration.clone();
        let entry = entry.clone();
        Box::pin(async move {
            registry.replace_source(
                &registration,
                2,
                vec![entry.clone()],
                4096,
                Arc::new(TestProvider::new("replacement-body")),
            )?;
            Ok(Some(SkillContent {
                text: "stale-body".to_string(),
                version: entry.version,
                media_type: "text/markdown",
            }))
        })
    }
}


struct RevokingProvider {
    gate: Arc<MockGate>,
    source_id: SkillSourceId,
    content: String,
}

impl SkillContentProvider for RevokingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let gate = Arc::clone(&self.gate);
        let source_id = self.source_id.clone();
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(async move {
            gate.set(source_id.as_str(), SkillTrustState::Revoked);
            Ok::<Option<SkillContent>, CoreError>(Some(SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            }))
        })
    }
}

struct NarrowingProvider {
    target_scope: Scope,
    content: String,
}

impl SkillContentProvider for NarrowingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let target_scope = self.target_scope.clone();
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(async move {
            let mut narrowed = SkillScopePolicy::default();
            narrowed.allowed_ids = Some(BTreeSet::new());
            target_scope.set_local(&keys::SKILLS_SCOPE_POLICY, narrowed);
            Ok::<Option<SkillContent>, CoreError>(Some(SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            }))
        })
    }
}

struct CountingProvider {
    calls: Arc<AtomicUsize>,
    content: String,
}

impl CountingProvider {
    fn new(calls: Arc<AtomicUsize>, content: &str) -> Self {
        Self {
            calls,
            content: content.to_string(),
        }
    }
}

impl SkillContentProvider for CountingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(ready::<CoreResult<Option<SkillContent>>>(Ok(Some(
            SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            },
        ))))
    }
}

struct DisablingProvider {
    registry: Arc<SkillRegistry>,
    registration: SkillRegistration,
    revision: u64,
    entries: Vec<SkillMetadata>,
    budget: usize,
    content: String,
}

impl SkillContentProvider for DisablingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let registry = Arc::clone(&self.registry);
        let registration = self.registration.clone();
        let revision = self.revision;
        let entries = self.entries.clone();
        let budget = self.budget;
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(async move {
            registry
                .replace_config_source(
                    &registration,
                    revision,
                    false,
                    entries,
                    budget,
                    Arc::new(TestProvider::new("disabled-replacement")),
                )
                .unwrap();
            Ok::<Option<SkillContent>, CoreError>(Some(SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            }))
        })
    }
}

struct PendingActivationService;

impl SkillActivationService for PendingActivationService {
    fn activate<'a>(
        &'a self,
        _scope: &'a Scope,
        _id: &'a SkillId,
        _origin: SkillActivationOrigin,
    ) -> SkillFuture<'a, CoreResult<SkillActivation>> {
        Box::pin(pending::<CoreResult<SkillActivation>>())
    }

    fn revoke<'a>(
        &'a self,
        _scope: &'a Scope,
        _id: &'a SkillId,
        _reason: SkillOmissionReason,
    ) -> SkillFuture<'a, CoreResult<Option<SkillActivation>>> {
        Box::pin(pending::<CoreResult<Option<SkillActivation>>>())
    }
}

// Independent canonical `{items, omitted}` renderer used by the tests.
fn render_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{0009}' => out.push_str("\\t"),
            '\u{000A}' => out.push_str("\\n"),
            '\u{000C}' => out.push_str("\\f"),
            '\u{000D}' => out.push_str("\\r"),
            ch if (ch as u32) <= 0x1F => out.push_str(&format!("\\u{:04x}", ch as u32)),
            ch => out.push(ch),
        }
    }
    out.push('"');
}

fn render_string_array(out: &mut String, values: &[String]) {
    out.push('[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        render_json_string(out, value);
    }
    out.push(']');
}

fn render_item(item: &SkillMetadata) -> String {
    let mut out = String::new();
    out.push_str("{\"id\":");
    render_json_string(&mut out, item.id.as_str());
    out.push_str(",\"source_id\":");
    render_json_string(&mut out, item.source.source_id.as_str());
    out.push_str(",\"version\":");
    render_json_string(&mut out, item.version.as_str());
    out.push_str(",\"name\":");
    render_json_string(&mut out, &item.name);
    out.push_str(",\"description\":");
    render_json_string(&mut out, &item.description);
    out.push_str(",\"tags\":");
    render_string_array(&mut out, &item.tags);
    if let Some(when_to_use) = &item.when_to_use {
        out.push_str(",\"when_to_use\":");
        render_json_string(&mut out, when_to_use);
    }
    if let Some(allowed_tools) = &item.allowed_tools {
        out.push_str(",\"allowed_tools\":");
        render_string_array(&mut out, allowed_tools);
    }
    out.push_str(",\"metadata\":{");
    for (index, (key, value)) in item.metadata.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        render_json_string(&mut out, key);
        out.push(':');
        render_json_string(&mut out, value);
    }
    out.push_str("},\"has_resources\":");
    out.push_str(if item.has_resources { "true" } else { "false" });
    out.push('}');
    out
}

fn render_diagnostic(diagnostic: &SkillOmissionDiagnostic) -> String {
    let mut out = String::from("{");
    let mut first = true;
    if let Some(id) = &diagnostic.id {
        out.push_str("\"id\":");
        render_json_string(&mut out, id.as_str());
        first = false;
    }
    if let Some(source_id) = &diagnostic.source_id {
        if !first {
            out.push(',');
        }
        out.push_str("\"source_id\":");
        render_json_string(&mut out, source_id.as_str());
        first = false;
    }
    if !first {
        out.push(',');
    }
    out.push_str("\"reason\":");
    render_json_string(&mut out, diagnostic.reason.as_str());
    out.push('}');
    out
}

fn render_catalog(entries: &[SkillMetadata], omitted: &[SkillOmissionDiagnostic]) -> String {
    let mut out = String::from("{\"items\":[");
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&render_item(entry));
    }
    out.push_str("],\"omitted\":[");
    for (index, diagnostic) in omitted.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&render_diagnostic(diagnostic));
    }
    out.push_str("]}");
    out
}

fn sort_omitted(omitted: &mut [SkillOmissionDiagnostic]) {
    omitted.sort_by(|left, right| {
        (
            left.reason.as_str(),
            left.id.as_ref(),
            left.source_id.as_ref(),
        )
            .cmp(&(
                right.reason.as_str(),
                right.id.as_ref(),
                right.source_id.as_ref(),
            ))
    });
}

fn expected_budget_result(
    mut entries: Vec<SkillMetadata>,
    mut omitted: Vec<SkillOmissionDiagnostic>,
    bound: usize,
) -> Option<(Vec<SkillMetadata>, Vec<SkillOmissionDiagnostic>)> {
    entries.sort_by(|left, right| {
        (&left.id, &left.source.source_id).cmp(&(&right.id, &right.source.source_id))
    });
    loop {
        if render_catalog(&entries, &omitted).chars().count() <= bound {
            sort_omitted(&mut omitted);
            return Some((entries, omitted));
        }
        let removed = entries.pop()?;
        omitted.push(SkillOmissionDiagnostic {
            id: Some(removed.id),
            source_id: Some(removed.source.source_id),
            reason: SkillOmissionReason::BudgetExceeded,
        });
    }
}

#[test]
fn identifiers_validate_and_errors_are_value_free() {
    let long_id = "x".repeat(64);
    for valid in ["a", "a0", "0a", "a_b-c", long_id.as_str()] {
        assert_eq!(SkillId::new(valid).unwrap().as_str(), valid);
        assert_eq!(SkillSourceId::new(valid).unwrap().as_str(), valid);
    }
    for invalid in [
        String::new(),
        "A".to_string(),
        "Bad/Id".to_string(),
        "a.b".to_string(),
        "a\\b".to_string(),
        "a b".to_string(),
        "a\nb".to_string(),
        "x".repeat(65),
    ] {
        let id_error = SkillId::new(invalid.clone()).unwrap_err();
        let source_error = SkillSourceId::new(invalid.clone()).unwrap_err();
        for error in [id_error, source_error] {
            match error {
                CoreError::External { extension, message } => {
                    assert_eq!(extension, "skills");
                    assert!(!message.contains("Bad/Id"));
                    assert!(!message.contains('/'));
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
    }

    assert_eq!(SkillVersion::new("v1").unwrap().as_str(), "v1");
    assert_eq!(SkillVersion::new("é🚀").unwrap().as_str(), "é🚀");
    assert_eq!(
        SkillVersion::new("v".repeat(128)).unwrap().as_str().len(),
        128
    );
    for invalid in [String::new(), "v".repeat(129), "a\nb".to_string(), "a\u{0007}b".to_string()] {
        let error = SkillVersion::new(invalid).unwrap_err();
        assert!(matches!(
            error,
            CoreError::External { ref extension, .. } if extension.as_str() == "skills"
        ));
    }
}

#[test]
fn omission_reason_spellings_are_stable_and_value_free() {
    let reasons = [
        (SkillOmissionReason::BudgetExceeded, "budget_exceeded"),
        (SkillOmissionReason::Untrusted, "untrusted"),
        (SkillOmissionReason::Revoked, "revoked"),
        (SkillOmissionReason::OutOfScope, "out_of_scope"),
        (SkillOmissionReason::AmbiguousId, "ambiguous_id"),
        (SkillOmissionReason::Disabled, "disabled"),
        (SkillOmissionReason::Hidden, "hidden"),
        (SkillOmissionReason::SourceUnavailable, "source_unavailable"),
    ];
    let unique: BTreeSet<&str> = reasons.iter().map(|(_, spelling)| *spelling).collect();
    assert_eq!(unique.len(), reasons.len());
    for (reason, spelling) in reasons {
        assert_eq!(reason.as_str(), spelling);
        assert_eq!(reason.to_string(), spelling);
    }
}

#[test]
fn registry_registration_revisions_and_publication() {
    let scope = scope();
    let registry = SkillRegistry::new();

    let empty = registry.catalog(&scope, None).unwrap();
    assert_eq!(
        empty,
        SkillCatalogSnapshot {
            generation: 0,
            configured_char_budget: usize::MAX,
            entries: Vec::new(),
            omitted: Vec::new(),
        }
    );

    let registration = registry.register_source(sid("config")).unwrap();
    assert!(registry.register_source(sid("config")).is_err());
    // No publication before the first replace_source.
    assert_eq!(registry.catalog(&scope, None).unwrap().generation, 0);

    let provider = Arc::new(TestProvider::new("body-v1"));
    registry
        .replace_source(
            &registration,
            1,
            vec![
                metadata("zeta", "config", true, "v1"),
                metadata("alpha", "config", true, "v1"),
            ],
            4096,
            provider,
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(snapshot.generation, 1);
    assert_eq!(snapshot.configured_char_budget, 4096);
    let ids: Vec<&str> = snapshot
        .entries
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(ids, vec!["alpha", "zeta"]);
    assert!(snapshot.omitted.is_empty());

    // Non-increasing revisions fail without mutation.
    for stale in [1, 0] {
        let error = registry
            .replace_source(
                &registration,
                stale,
                vec![metadata("other", "config", true, "v9")],
                10,
                Arc::new(TestProvider::new("stale")),
            )
            .unwrap_err();
        assert!(matches!(error, CoreError::External { .. }));
        let unchanged = registry.catalog(&scope, None).unwrap();
        assert_eq!(unchanged.generation, 1);
        assert_eq!(unchanged.entries, snapshot.entries);
    }

    // Revisions are independent per source.
    let second = registry.register_source(sid("extension")).unwrap();
    registry
        .replace_source(
            &second,
            7,
            vec![metadata("beta", "extension", true, "v1")],
            4096,
            Arc::new(TestProvider::new("beta-body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(snapshot.generation, 2);
    let keys: Vec<(&str, &str)> = snapshot
        .entries
        .iter()
        .map(|entry| (entry.id.as_str(), entry.source.source_id.as_str()))
        .collect();
    assert_eq!(keys, vec![("alpha", "config"), ("beta", "extension"), ("zeta", "config")]);

    // Unregistering a published source advances generation; re-registration invalidates old token.
    registry.unregister_source(&second).unwrap();
    let after_unregister = registry.catalog(&scope, None).unwrap();
    assert_eq!(after_unregister.generation, 3);
    assert_eq!(
        after_unregister
            .entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "zeta"]
    );
    assert!(registry
        .replace_source(
            &second,
            8,
            vec![metadata("beta", "extension", true, "v2")],
            4096,
            Arc::new(TestProvider::new("beta")),
        )
        .is_err());
    assert!(registry.unregister_source(&second).is_err());
    assert_eq!(registry.catalog(&scope, None).unwrap().generation, 3);

    let reregistered = registry.register_source(sid("extension")).unwrap();
    // Unpublished registration/unregistration is not an effective catalog change.
    registry.unregister_source(&reregistered).unwrap();
    assert_eq!(registry.catalog(&scope, None).unwrap().generation, 3);

    // Handle drop does not unregister; a retained clone still owns the source capability.
    let dropped_clone = registration.clone();
    drop(dropped_clone);
    registry
        .replace_source(
            &registration,
            2,
            vec![metadata("alpha", "config", true, "v2")],
            4096,
            Arc::new(TestProvider::new("body-v2")),
        )
        .unwrap();
    assert_eq!(registry.catalog(&scope, None).unwrap().generation, 4);
}

#[test]
fn registry_duplicate_source_and_foreign_tokens_are_rejected() {
    let first = SkillRegistry::new();
    let second = SkillRegistry::new();
    let first_token = first.register_source(sid("config")).unwrap();
    let second_token = second.register_source(sid("config")).unwrap();

    assert!(first.register_source(sid("config")).is_err());
    assert!(first
        .replace_source(
            &second_token,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .is_err());
    assert!(first.unregister_source(&second_token).is_err());
    assert!(second
        .replace_source(
            &first_token,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .is_err());
    assert_eq!(first.catalog(&scope(), None).unwrap().generation, 0);
    assert_eq!(second.catalog(&scope(), None).unwrap().generation, 0);
}

#[test]
fn registry_intra_source_duplicates_and_mismatched_sources_are_atomic() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let before = registry.catalog(&scope, None).unwrap();

    let duplicate = registry
        .replace_source(
            &registration,
            2,
            vec![
                metadata("alpha", "config", true, "v2"),
                metadata("alpha", "config", true, "v2"),
            ],
            4096,
            Arc::new(TestProvider::new("duplicate")),
        )
        .unwrap_err();
    assert!(matches!(duplicate, CoreError::External { .. }));

    let mismatched = registry
        .replace_source(
            &registration,
            2,
            vec![metadata("alpha", "other", true, "v2")],
            4096,
            Arc::new(TestProvider::new("mismatched")),
        )
        .unwrap_err();
    assert!(matches!(mismatched, CoreError::External { .. }));

    let after = registry.catalog(&scope, None).unwrap();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.entries, before.entries);
}

#[test]
fn registry_idempotent_and_changed_version_publication_is_atomic() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();

    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            900,
            Arc::new(TestProvider::new("old-body")),
        )
        .unwrap();
    let first = registry.catalog(&scope, None).unwrap();
    assert_eq!(first.entries[0].version, ver("v1"));
    let first_body = block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
        .unwrap()
        .unwrap();
    assert_eq!(first_body.text, "old-body");
    assert_eq!(first_body.version, ver("v1"));

    // The tuple identifies one skill, but metadata and provider may change in a new generation.
    let mut replacement = metadata("alpha", "config", true, "v1");
    replacement.description = "Updated description".to_string();
    registry
        .replace_source(
            &registration,
            2,
            vec![replacement.clone()],
            700,
            Arc::new(TestProvider::new("new-body")),
        )
        .unwrap();
    let second = registry.catalog(&scope, None).unwrap();
    assert_eq!(second.generation, first.generation + 1);
    assert_eq!(second.configured_char_budget, 700);
    assert_eq!(second.entries[0].version, ver("v1"));
    assert_eq!(second.entries[0], replacement);
    let second_body =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(second_body.text, "new-body");
    assert_eq!(second_body.version, ver("v1"));

    // Changed version replaces prior state and serves the new declaration version.
    registry
        .replace_source(
            &registration,
            3,
            vec![metadata("alpha", "config", true, "v2")],
            700,
            Arc::new(TestProvider::new("v2-body")),
        )
        .unwrap();
    let third = registry.catalog(&scope, None).unwrap();
    assert_eq!(third.entries[0].version, ver("v2"));
    let third_body =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(third_body.text, "v2-body");
    assert_eq!(third_body.version, ver("v2"));
}

#[test]
fn registry_ambiguous_cross_source_fails_closed() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let first = registry.register_source(sid("s-a")).unwrap();
    let second = registry.register_source(sid("s-b")).unwrap();
    let third = registry.register_source(sid("s-c")).unwrap();

    registry
        .replace_source(
            &first,
            1,
            vec![
                metadata("dup", "s-a", true, "v1"),
                metadata("unique", "s-a", true, "v1"),
            ],
            4096,
            Arc::new(TestProvider::new("a-dup")),
        )
        .unwrap();
    registry
        .replace_source(
            &second,
            1,
            vec![metadata("dup", "s-b", true, "v1")],
            4096,
            Arc::new(TestProvider::new("b-dup")),
        )
        .unwrap();
    // Untrusted duplicate must not poison or collide with the trusted identity.
    registry
        .replace_source(
            &third,
            1,
            vec![metadata("unique", "s-c", false, "v1")],
            4096,
            Arc::new(TestProvider::new("c-unique")),
        )
        .unwrap();

    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(
        snapshot
            .entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        vec!["unique"]
    );
    assert_eq!(
        snapshot.omitted,
        vec![
            SkillOmissionDiagnostic {
                id: Some(kid("dup")),
                source_id: Some(sid("s-a")),
                reason: SkillOmissionReason::AmbiguousId,
            },
            SkillOmissionDiagnostic {
                id: Some(kid("dup")),
                source_id: Some(sid("s-b")),
                reason: SkillOmissionReason::AmbiguousId,
            },
        ]
    );
    let metadata_error = registry.get_metadata(&scope, &kid("dup")).unwrap_err();
    let load_error =
        block_on(registry.load_resource(&scope, &kid("dup"), &SkillResourceKind::Body)).unwrap_err();
    for error in [metadata_error, load_error] {
        assert!(matches!(
            error,
            CoreError::External { ref extension, .. } if extension.as_str() == "skills"
        ));
    }
    // The trusted unique entry survives even though an untrusted source also declares it.
    let (unique_generation, unique) = registry.get_metadata(&scope, &kid("unique")).unwrap().unwrap();
    assert_eq!(unique_generation, snapshot.generation);
    assert_eq!(unique.source.source_id, sid("s-a"));
    let unique_body =
        block_on(registry.load_resource(&scope, &kid("unique"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(unique_body.text, "a-dup");
}

#[test]
fn registry_catalog_rendered_budget_matches_canonical_chars() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();

    let mut alpha = metadata("alpha", "config", true, "v1");
    alpha.name = "Alpha \"quoted\"".to_string();
    alpha.description =
        "line1\nline2\tctrl\u{0001} slash\\ quote\" é 控制 🚀".to_string();
    alpha.tags = vec!["t\"1".to_string(), "t\\2".to_string(), "标签".to_string()];
    alpha.when_to_use = Some("when\tnow".to_string());
    alpha.allowed_tools = Some(vec!["read".to_string(), "write".to_string()]);
    alpha.metadata.insert("z".to_string(), "last".to_string());
    alpha.metadata.insert("a".to_string(), "va\"l\\ue".to_string());
    alpha.has_resources = true;

    let mut zeta = metadata("zeta", "config", true, "v1");
    zeta.description = "控制\nchar\u{0002}".to_string();
    zeta.tags = Vec::new();
    zeta.when_to_use = None;
    zeta.allowed_tools = None;
    zeta.metadata = BTreeMap::new();
    zeta.has_resources = false;

    let expected_items = vec![alpha.clone(), zeta.clone()];
    let full_rendered = render_catalog(&expected_items, &[]);
    let full_budget = full_rendered.chars().count();

    registry
        .replace_source(
            &registration,
            1,
            vec![zeta.clone(), alpha.clone()],
            full_budget,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(snapshot.generation, 1);
    assert_eq!(snapshot.configured_char_budget, full_budget);
    assert_eq!(snapshot.entries, expected_items);
    assert!(snapshot.omitted.is_empty());
    assert_eq!(render_catalog(&snapshot.entries, &snapshot.omitted).chars().count(), full_budget);
    assert!(full_budget <= snapshot.configured_char_budget);

    // A tight budget omits whole trailing entries without truncating descriptions.
    let tight_budget = full_budget - 1;
    registry
        .replace_source(
            &registration,
            2,
            vec![zeta.clone(), alpha.clone()],
            tight_budget,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(snapshot.configured_char_budget, tight_budget);
    let expected = expected_budget_result(expected_items.clone(), Vec::new(), tight_budget).unwrap();
    assert_eq!(snapshot.entries, expected.0);
    assert_eq!(snapshot.omitted, expected.1);
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(snapshot.entries[0].description, alpha.description);
    assert_eq!(
        snapshot.omitted,
        vec![SkillOmissionDiagnostic {
            id: Some(kid("zeta")),
            source_id: Some(sid("config")),
            reason: SkillOmissionReason::BudgetExceeded,
        }]
    );
    assert!(render_catalog(&snapshot.entries, &snapshot.omitted).chars().count() <= tight_budget);

    // Omitting all entries still counts both BudgetExceeded diagnostics.
    let all_omitted_rendered = render_catalog(
        &[],
        &[
            SkillOmissionDiagnostic {
                id: Some(kid("zeta")),
                source_id: Some(sid("config")),
                reason: SkillOmissionReason::BudgetExceeded,
            },
            SkillOmissionDiagnostic {
                id: Some(kid("alpha")),
                source_id: Some(sid("config")),
                reason: SkillOmissionReason::BudgetExceeded,
            },
        ],
    );
    let minimal_with_diagnostics = all_omitted_rendered.chars().count();
    registry
        .replace_source(
            &registration,
            3,
            vec![zeta.clone(), alpha.clone()],
            minimal_with_diagnostics,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert_eq!(
        snapshot.omitted,
        vec![
            SkillOmissionDiagnostic {
                id: Some(kid("alpha")),
                source_id: Some(sid("config")),
                reason: SkillOmissionReason::BudgetExceeded,
            },
            SkillOmissionDiagnostic {
                id: Some(kid("zeta")),
                source_id: Some(sid("config")),
                reason: SkillOmissionReason::BudgetExceeded,
            },
        ]
    );
}

#[test]
fn registry_catalog_caller_cap_only_narrows_and_configured_budget_is_tightest() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let first = registry.register_source(sid("s-a")).unwrap();
    let second = registry.register_source(sid("s-b")).unwrap();

    let item_a = metadata("alpha", "s-a", true, "v1");
    let item_b = metadata("beta", "s-b", true, "v1");
    let full_len = render_catalog(&[item_a.clone(), item_b.clone()], &[]).chars().count();
    assert!(full_len > 100);

    registry
        .replace_source(
            &first,
            1,
            vec![item_a.clone()],
            100_000,
            Arc::new(TestProvider::new("a")),
        )
        .unwrap();
    registry
        .replace_source(
            &second,
            1,
            vec![item_b.clone()],
            50_000,
            Arc::new(TestProvider::new("b")),
        )
        .unwrap();

    // Tightest configured bound is reported; a larger caller cap never widens it.
    let snapshot = registry.catalog(&scope, Some(usize::MAX)).unwrap();
    assert_eq!(snapshot.configured_char_budget, 50_000);
    assert_eq!(snapshot.entries.len(), 2);

    // Smaller caller cap narrows the effective bound while the snapshot keeps the configured one.
    let cap = full_len - 1;
    let snapshot = registry.catalog(&scope, Some(cap)).unwrap();
    assert_eq!(snapshot.configured_char_budget, 50_000);
    let expected = expected_budget_result(vec![item_a.clone(), item_b.clone()], Vec::new(), cap)
        .unwrap();
    assert_eq!(snapshot.entries, expected.0);
    assert_eq!(snapshot.omitted, expected.1);

    // A configured bound that omits an entry cannot be widened by a larger caller cap.
    let small_configured = full_len - 1;
    registry
        .replace_source(
            &first,
            2,
            vec![item_a.clone()],
            small_configured,
            Arc::new(TestProvider::new("a")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, Some(usize::MAX)).unwrap();
    assert_eq!(snapshot.configured_char_budget, small_configured);
    assert_eq!(snapshot.entries, vec![item_a.clone()]);
    assert_eq!(
        snapshot.omitted,
        vec![SkillOmissionDiagnostic {
            id: Some(kid("beta")),
            source_id: Some(sid("s-b")),
            reason: SkillOmissionReason::BudgetExceeded,
        }]
    );

    // Unregistering sources restores the tightest remaining configured bound.
    registry.unregister_source(&second).unwrap();
    let snapshot = registry.catalog(&scope, Some(usize::MAX)).unwrap();
    assert_eq!(snapshot.configured_char_budget, small_configured);
    assert_eq!(snapshot.entries, vec![item_a]);
    assert!(snapshot.omitted.is_empty());

    registry.unregister_source(&first).unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(snapshot.configured_char_budget, usize::MAX);
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
}

#[test]
fn registry_catalog_impossible_envelope_is_limit_exceeded() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            0,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let error = registry.catalog(&scope, None).unwrap_err();
    assert!(matches!(
        error,
        CoreError::LimitExceeded { ref resource, limit: 0 } if resource.as_str() == "skills.catalog"
    ));

    // Caller cap of 0 on an otherwise unbounded catalog is also impossible.
    registry
        .replace_source(
            &registration,
            2,
            vec![],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let error = registry.catalog(&scope, Some(0)).unwrap_err();
    assert!(matches!(error, CoreError::LimitExceeded { limit: 0, .. }));
}

#[test]
fn registry_budget_orders_ambiguous_and_budget_diagnostics_deterministically() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let first = registry.register_source(sid("s-a")).unwrap();
    let second = registry.register_source(sid("s-b")).unwrap();
    registry
        .replace_source(
            &first,
            1,
            vec![
                metadata("dup", "s-a", true, "v1"),
                metadata("zzz", "s-a", true, "v1"),
            ],
            4096,
            Arc::new(TestProvider::new("a")),
        )
        .unwrap();
    registry
        .replace_source(
            &second,
            1,
            vec![metadata("dup", "s-b", true, "v1")],
            4096,
            Arc::new(TestProvider::new("b")),
        )
        .unwrap();

    let ambiguous = vec![
        SkillOmissionDiagnostic {
            id: Some(kid("dup")),
            source_id: Some(sid("s-a")),
            reason: SkillOmissionReason::AmbiguousId,
        },
        SkillOmissionDiagnostic {
            id: Some(kid("dup")),
            source_id: Some(sid("s-b")),
            reason: SkillOmissionReason::AmbiguousId,
        },
    ];
    let zzz = metadata("zzz", "s-a", true, "v1");
    let full = render_catalog(&[zzz.clone()], &ambiguous);
    let bound = full.len() - 1;
    registry
        .replace_source(
            &first,
            2,
            vec![metadata("dup", "s-a", true, "v1"), zzz.clone()],
            bound,
            Arc::new(TestProvider::new("a")),
        )
        .unwrap();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert_eq!(
        snapshot.omitted,
        vec![
            SkillOmissionDiagnostic {
                id: Some(kid("dup")),
                source_id: Some(sid("s-a")),
                reason: SkillOmissionReason::AmbiguousId,
            },
            SkillOmissionDiagnostic {
                id: Some(kid("dup")),
                source_id: Some(sid("s-b")),
                reason: SkillOmissionReason::AmbiguousId,
            },
            SkillOmissionDiagnostic {
                id: Some(kid("zzz")),
                source_id: Some(sid("s-a")),
                reason: SkillOmissionReason::BudgetExceeded,
            },
        ]
    );
    assert!(render_catalog(&snapshot.entries, &snapshot.omitted).chars().count() <= bound);
}

#[test]
fn trust_gate_narrows_and_untrusted_never_exposes_or_shadows() {
    // Without a gate: trusted_origin == false is always Untrusted.
    let plain_scope = scope();
    let registry = SkillRegistry::new();
    let untrusted = registry.register_source(sid("untrusted")).unwrap();
    registry
        .replace_source(
            &untrusted,
            1,
            vec![metadata("hidden", "untrusted", false, "v1")],
            4096,
            Arc::new(TestProvider::new("untrusted-body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&plain_scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    assert!(registry
        .get_metadata(&plain_scope, &kid("hidden"))
        .unwrap_err()
        .to_string()
        .contains("unavailable"));
    assert!(block_on(registry.load_resource(
        &plain_scope,
        &kid("hidden"),
        &SkillResourceKind::Body
    ))
    .is_err());

    // With a gate: Trusted never upgrades trusted_origin == false.
    let gated_scope = scope();
    let mock = Arc::new(MockGate::new());
    let gate: Arc<dyn SkillTrustGate> = mock.clone();
    gated_scope
        .register_service::<dyn SkillTrustGate>(gate)
        .unwrap();
    let registry = SkillRegistry::new();
    let untrusted = registry.register_source(sid("untrusted")).unwrap();
    let trusted = registry.register_source(sid("trusted")).unwrap();
    registry
        .replace_source(
            &untrusted,
            1,
            vec![
                metadata("false-origin", "untrusted", false, "v1"),
                metadata("shared", "untrusted", false, "v1"),
            ],
            4096,
            Arc::new(TestProvider::new("untrusted-body")),
        )
        .unwrap();
    registry
        .replace_source(
            &trusted,
            1,
            vec![metadata("shared", "trusted", true, "v1")],
            4096,
            Arc::new(TestProvider::new("trusted-body")),
        )
        .unwrap();
    let snapshot = registry.catalog(&gated_scope, None).unwrap();
    assert_eq!(
        snapshot
            .entries
            .iter()
            .map(|entry| (entry.id.as_str(), entry.source.source_id.as_str()))
            .collect::<Vec<_>>(),
        vec![("shared", "trusted")]
    );
    assert!(snapshot.omitted.is_empty());
    assert!(registry
        .get_metadata(&gated_scope, &kid("false-origin"))
        .is_err());
    assert!(block_on(registry.load_resource(
        &gated_scope,
        &kid("false-origin"),
        &SkillResourceKind::Body
    ))
    .is_err());
    let (shared_generation, shared) = registry
        .get_metadata(&gated_scope, &kid("shared"))
        .unwrap()
        .unwrap();
    assert_eq!(shared_generation, snapshot.generation);
    assert_eq!(shared.source.source_id, sid("trusted"));
    let shared_body = block_on(registry.load_resource(
        &gated_scope,
        &kid("shared"),
        &SkillResourceKind::Body,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(shared_body.text, "trusted-body");
    assert!(mock.calls() > 0);

    // Gate Untrusted and Revoked hide entries and never collide with trusted identities.
    mock.set("trusted", SkillTrustState::Untrusted);
    let snapshot = registry.catalog(&gated_scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    assert!(registry
        .get_metadata(&gated_scope, &kid("shared"))
        .is_err());
    assert!(block_on(registry.load_resource(
        &gated_scope,
        &kid("shared"),
        &SkillResourceKind::Body
    ))
    .is_err());

    mock.set("trusted", SkillTrustState::Revoked);
    let snapshot = registry.catalog(&gated_scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    assert!(registry
        .get_metadata(&gated_scope, &kid("shared"))
        .is_err());
}

struct PostEvalUnregisterGate {
    armed: AtomicBool,
    registry: Arc<SkillRegistry>,
    registration: Mutex<Option<SkillRegistration>>,
}

impl PostEvalUnregisterGate {
    fn new(registry: Arc<SkillRegistry>) -> Self {
        Self {
            armed: AtomicBool::new(false),
            registry,
            registration: Mutex::new(None),
        }
    }

    fn set_registration(&self, registration: SkillRegistration) {
        *self.registration.lock().unwrap() = Some(registration);
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
}

impl SkillTrustGate for PostEvalUnregisterGate {
    fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
        if self.armed.swap(false, Ordering::SeqCst) {
            if let Some(registration) = self.registration.lock().unwrap().clone() {
                let _ = self.registry.unregister_source(&registration);
            }
        }
        Ok(SkillTrustState::Trusted)
    }
}

struct ArmingProvider {
    gate: Arc<PostEvalUnregisterGate>,
    content: String,
}

impl SkillContentProvider for ArmingProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        let gate = Arc::clone(&self.gate);
        let content = self.content.clone();
        let version = entry.version.clone();
        Box::pin(async move {
            gate.arm();
            Ok::<Option<SkillContent>, CoreError>(Some(SkillContent {
                text: content,
                version,
                media_type: "text/markdown",
            }))
        })
    }
}

#[test]
fn load_resource_rechecks_generation_after_final_eligibility_evaluation() {
    let scope = scope();
    let registry = Arc::new(SkillRegistry::new());
    let gate = Arc::new(PostEvalUnregisterGate::new(Arc::clone(&registry)));
    let gate_trait: Arc<dyn SkillTrustGate> = gate.clone();
    scope
        .register_service::<dyn SkillTrustGate>(gate_trait)
        .unwrap();
    let registration = registry.register_source(sid("config")).unwrap();
    gate.set_registration(registration.clone());
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(ArmingProvider {
                gate: Arc::clone(&gate),
                content: "retired-body".to_string(),
            }),
        )
        .unwrap();

    // The provider arms the gate; the reauthorization gate check then publishes a replacement
    // between the pre-evaluation generation check and the byte release.
    let result = block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body));
    assert!(result.is_err());
    assert!(registry.catalog(&scope, None).unwrap().entries.is_empty());
}

#[test]
fn get_metadata_rechecks_generation_after_eligibility_evaluation() {
    let scope = scope();
    let registry = Arc::new(SkillRegistry::new());
    let gate = Arc::new(PostEvalUnregisterGate::new(Arc::clone(&registry)));
    let gate_trait: Arc<dyn SkillTrustGate> = gate.clone();
    scope
        .register_service::<dyn SkillTrustGate>(gate_trait)
        .unwrap();
    let registration = registry.register_source(sid("config")).unwrap();
    gate.set_registration(registration.clone());
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();

    // The gate check publishes/unregisters during eligibility evaluation; the pair must not be
    // released for the retired generation.
    gate.arm();
    let result = registry.get_metadata(&scope, &kid("alpha"));
    assert!(result.is_err());
    assert!(registry.catalog(&scope, None).unwrap().entries.is_empty());
}

#[test]
fn direct_reads_are_budget_independent_and_generation_bound() {
    let scope = scope();
    let registry = SkillRegistry::new();
    assert!(registry
        .get_metadata(&scope, &kid("alpha"))
        .unwrap()
        .is_none());

    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            0,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();

    // Listing is impossible under the zero budget, but direct metadata/body admission is not
    // coupled to catalog rendering limits.
    let error = registry.catalog(&scope, None).unwrap_err();
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
    let (generation, meta) = registry
        .get_metadata(&scope, &kid("alpha"))
        .unwrap()
        .unwrap();
    assert_eq!(generation, 1);
    assert_eq!(meta.id, kid("alpha"));
    let body =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(body.text, "body");

    // The returned pair tracks the accepted registry generation, not a source-local revision.
    let second = registry.register_source(sid("extension")).unwrap();
    registry
        .replace_source(
            &second,
            7,
            vec![metadata("beta", "extension", true, "v1")],
            0,
            Arc::new(TestProvider::new("beta-body")),
        )
        .unwrap();
    registry
        .replace_source(
            &registration,
            2,
            vec![metadata("alpha", "config", true, "v2")],
            0,
            Arc::new(TestProvider::new("body-v2")),
        )
        .unwrap();
    let (generation, meta) = registry
        .get_metadata(&scope, &kid("alpha"))
        .unwrap()
        .unwrap();
    assert_eq!(generation, 3);
    assert_eq!(meta.version, ver("v2"));
    let body =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(body.text, "body-v2");
    assert_eq!(body.version, ver("v2"));
    let error = registry.catalog(&scope, None).unwrap_err();
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
}

#[test]
fn trust_revocation_is_immediate_and_gate_errors_fail_closed() {
    let scope = scope();
    let mock = Arc::new(MockGate::new());
    let gate: Arc<dyn SkillTrustGate> = mock.clone();
    scope.register_service::<dyn SkillTrustGate>(gate).unwrap();

    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    assert_eq!(registry.catalog(&scope, None).unwrap().entries.len(), 1);

    mock.set("config", SkillTrustState::Revoked);
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    assert!(registry.get_metadata(&scope, &kid("alpha")).is_err());
    assert!(block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body)).is_err());

    mock.set("config", SkillTrustState::Trusted);
    assert_eq!(registry.catalog(&scope, None).unwrap().entries.len(), 1);

    mock.fail();
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    let error = registry.get_metadata(&scope, &kid("alpha")).unwrap_err();
    assert!(matches!(
        error,
        CoreError::External { ref extension, ref message }
            if extension.as_str() == "skills" && !message.contains("gate unavailable")
    ));
    assert!(block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body)).is_err());
}

#[test]
fn same_version_replacement_discards_inflight_load() {
    let scope = scope();
    let registry = Arc::new(SkillRegistry::new());
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(ReplacingProvider {
                registry: Arc::clone(&registry),
                registration: registration.clone(),
            }),
        )
        .unwrap();
    let (old_generation, old_metadata) = registry.get_metadata(&scope, &kid("alpha")).unwrap().unwrap();
    assert!(block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body)).is_err());
    let (new_generation, new_metadata) = registry.get_metadata(&scope, &kid("alpha")).unwrap().unwrap();
    assert_ne!(old_generation, new_generation);
    assert_eq!(old_metadata.version, new_metadata.version);
    let content = block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
        .unwrap()
        .unwrap();
    assert_eq!(content.text, "replacement-body");
    assert_eq!(content.version, old_metadata.version);
}

#[test]
fn load_resource_discards_inflight_generation_trust_and_scope_changes() {
    // Generation change during load.
    let generation_scope = scope();
    let registry = Arc::new(SkillRegistry::new());
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(UnregisteringProvider {
                registry: Arc::clone(&registry),
                registration: registration.clone(),
                content: "stale-body".to_string(),
            }),
        )
        .unwrap();
    let error = block_on(registry.load_resource(
        &generation_scope,
        &kid("alpha"),
        &SkillResourceKind::Body,
    ))
    .unwrap_err();
    assert!(matches!(error, CoreError::External { .. }));
    assert!(registry
        .catalog(&generation_scope, None)
        .unwrap()
        .entries
        .is_empty());

    // Trust revocation during load.
    let trust_scope = scope();
    let mock = Arc::new(MockGate::new());
    let gate: Arc<dyn SkillTrustGate> = mock.clone();
    trust_scope.register_service::<dyn SkillTrustGate>(gate).unwrap();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(RevokingProvider {
                gate: Arc::clone(&mock),
                source_id: sid("config"),
                content: "revoked-body".to_string(),
            }),
        )
        .unwrap();
    let error =
        block_on(registry.load_resource(&trust_scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap_err();
    assert!(matches!(error, CoreError::External { .. }));
    assert!(registry.catalog(&trust_scope, None).unwrap().entries.is_empty());

    // Scope narrowing during load.
    let root = scope();
    let child = root.fork();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "v1")],
            4096,
            Arc::new(NarrowingProvider {
                target_scope: child.clone(),
                content: "narrowed-body".to_string(),
            }),
        )
        .unwrap();
    let error = block_on(registry.load_resource(&child, &kid("alpha"), &SkillResourceKind::Body))
        .unwrap_err();
    assert!(matches!(error, CoreError::External { .. }));
    assert!(registry.catalog(&child, None).unwrap().entries.is_empty());
}

#[test]
fn load_resource_normalizes_declaration_version_and_propagates_cancellation() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &registration,
            1,
            vec![metadata("alpha", "config", true, "declared-v1")],
            4096,
            Arc::new(TestProvider::new("body").with_wrong_version()),
        )
        .unwrap();
    let content =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(content.version, ver("declared-v1"));
    assert_eq!(content.text, "body");
    assert_eq!(content.media_type, "text/markdown");

    let meta = block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Meta))
        .unwrap()
        .unwrap();
    assert_eq!(meta.version, ver("declared-v1"));
    assert_eq!(meta.media_type, "application/json");
    assert_eq!(meta.text, "{\"id\":\"alpha\"}");

    registry
        .replace_source(
            &registration,
            2,
            vec![metadata("alpha", "config", true, "declared-v1")],
            4096,
            Arc::new(CancelledProvider),
        )
        .unwrap();
    let error =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap_err();
    assert!(matches!(error, CoreError::Cancelled));

    // Absent ids return Ok(None); existing opaque resources remain body-free until loaded.
    assert!(block_on(registry.load_resource(&scope, &kid("missing"), &SkillResourceKind::Body))
        .unwrap()
        .is_none());
    assert!(registry.get_metadata(&scope, &kid("missing")).unwrap().is_none());
}

#[test]
fn scope_policy_narrow_is_monotonic_across_root_parent_child() {
    let default = SkillScopePolicy::default();
    assert_eq!(default.allowed_ids, None);
    assert!(default.denied_ids.is_empty());
    assert!(!default.allow_hidden_activation);
    assert!(default.permits(&kid("alpha"), false));
    assert!(!default.permits(&kid("alpha"), true));

    let mut requested = SkillScopePolicy::default();
    requested.allowed_ids = Some(BTreeSet::from([kid("a"), kid("b")]));
    let root_policy = default.narrow(&requested);
    assert_eq!(
        root_policy.allowed_ids,
        Some(BTreeSet::from([kid("a"), kid("b")]))
    );
    assert!(!root_policy.allow_hidden_activation);

    // None requested inherits the parent ceiling.
    let inherited = root_policy.narrow(&default);
    assert_eq!(inherited.allowed_ids, root_policy.allowed_ids);

    // Requested Some intersects; empty intersection denies all.
    let mut parent_requested = SkillScopePolicy::default();
    parent_requested.allowed_ids = Some(BTreeSet::from([kid("b"), kid("c")]));
    let parent_policy = root_policy.narrow(&parent_requested);
    assert_eq!(parent_policy.allowed_ids, Some(BTreeSet::from([kid("b")])));
    assert!(parent_policy.permits(&kid("b"), false));
    assert!(!parent_policy.permits(&kid("a"), false));
    assert!(!parent_policy.permits(&kid("c"), false));

    let mut empty = SkillScopePolicy::default();
    empty.allowed_ids = Some(BTreeSet::new());
    let child_policy = parent_policy.narrow(&empty);
    assert_eq!(child_policy.allowed_ids, Some(BTreeSet::new()));
    assert!(!child_policy.permits(&kid("b"), false));

    // Children cannot widen even when requesting a superset.
    let mut widen_attempt = SkillScopePolicy::default();
    widen_attempt.allowed_ids = Some(BTreeSet::from([kid("a"), kid("b"), kid("c")]));
    let narrowed = parent_policy.narrow(&widen_attempt);
    assert_eq!(narrowed.allowed_ids, Some(BTreeSet::from([kid("b")])));

    // Denied sets union and allow_hidden_activation ANDs.
    let mut parent = SkillScopePolicy {
        allowed_ids: Some(BTreeSet::from([kid("a"), kid("b")])),
        denied_ids: BTreeSet::from([kid("a")]),
        allow_hidden_activation: true,
    };
    let mut child = SkillScopePolicy::default();
    child.denied_ids = BTreeSet::from([kid("b")]);
    child.allow_hidden_activation = false;
    let combined = parent.narrow(&child);
    assert_eq!(combined.denied_ids, BTreeSet::from([kid("a"), kid("b")]));
    assert!(!combined.allow_hidden_activation);
    assert!(!combined.permits(&kid("a"), false));
    assert!(!combined.permits(&kid("b"), false));
    parent.allow_hidden_activation = true;
    assert!(parent.permits(&kid("b"), true));
    assert!(!parent.permits(&kid("a"), true));
    assert!(!parent.permits(&kid("c"), false));
}

#[test]
fn scope_policy_inherited_filtering_and_hidden_visibility() {
    let root = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    let mut visible = metadata("alpha", "config", true, "v1");
    let mut hidden = metadata("beta", "config", true, "v1");
    hidden.visibility = SkillVisibility::Hidden;
    let mut disabled = metadata("gamma", "config", true, "v1");
    disabled.enabled = false;
    visible.tags.push("visible".to_string());
    registry
        .replace_source(
            &registration,
            1,
            vec![visible.clone(), hidden.clone(), disabled.clone()],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();

    // Absent SKILLS_SCOPE_POLICY admits only trusted visible (Listed) skills.
    let snapshot = registry.catalog(&root, None).unwrap();
    assert_eq!(
        snapshot
            .entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha"]
    );
    assert!(snapshot.omitted.is_empty());
    assert!(registry.get_metadata(&root, &kid("beta")).is_err());
    assert!(registry.get_metadata(&root, &kid("gamma")).is_err());
    assert!(block_on(registry.load_resource(&root, &kid("beta"), &SkillResourceKind::Body)).is_err());

    // allow_hidden_activation permits direct hidden metadata/body access but not default listing.
    let mut allow_hidden = SkillScopePolicy::default();
    allow_hidden.allow_hidden_activation = true;
    root.set_local(&keys::SKILLS_SCOPE_POLICY, allow_hidden.clone());
    let (beta_generation, beta) = registry
        .get_metadata(&root, &kid("beta"))
        .unwrap()
        .unwrap();
    assert_eq!(beta_generation, snapshot.generation);
    assert_eq!(beta.id, kid("beta"));
    assert!(block_on(registry.load_resource(&root, &kid("beta"), &SkillResourceKind::Body))
        .unwrap()
        .is_some());
    assert_eq!(registry.catalog(&root, None).unwrap().entries.len(), 1);

    // Trusted-session descendants inherit the same policy, including hidden access.
    let child = root.fork();
    let grandchild = child.fork();
    for descendant in [&child, &grandchild] {
        assert_eq!(
            descendant.get_inherited(&keys::SKILLS_SCOPE_POLICY).unwrap(),
            Some(allow_hidden.clone())
        );
        assert!(registry.get_metadata(descendant, &kid("beta")).unwrap().is_some());
        assert_eq!(registry.catalog(descendant, None).unwrap().entries.len(), 1);
    }
}

#[test]
fn activations_collection_is_immutable_ordered_and_scoped() {
    let first = activation(
        "alpha",
        "config",
        "v1",
        1,
        SkillActivationOrigin::ExplicitUser,
        10,
    );
    let second = activation(
        "beta",
        "config",
        "v2",
        2,
        SkillActivationOrigin::ExplicitTool,
        20,
    );

    let empty = SkillActivations::new();
    assert!(empty.is_empty());
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.iter().count(), 0);
    let one = empty.with_activated(first.clone());
    assert!(empty.is_empty(), "with_activated must not mutate its source");
    assert_eq!(one.get(&kid("alpha")), Some(&first));
    let two = one.with_activated(second.clone());
    assert_eq!(
        two.iter()
            .map(|(id, activation)| (id.as_str(), activation.activated_at_ms))
            .collect::<Vec<_>>(),
        vec![("alpha", 10), ("beta", 20)]
    );
    let replaced = two.with_activated(activation(
        "alpha",
        "config",
        "v3",
        3,
        SkillActivationOrigin::HostConfigured,
        30,
    ));
    assert_eq!(two.get(&kid("alpha")).unwrap().version, ver("v1"));
    assert_eq!(replaced.get(&kid("alpha")).unwrap().version, ver("v3"));
    assert_eq!(replaced.len(), 2);
    let removed = two.without(&kid("alpha"));
    assert!(two.get(&kid("alpha")).is_some());
    assert!(removed.get(&kid("alpha")).is_none());
    assert_eq!(removed.get(&kid("beta")), Some(&second));

    // Agent records are read locally, even when an ancestor has a snapshot.
    let root = scope();
    assert!(root.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    let child = root.fork();
    assert!(child.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    assert!(child
        .update_local(&keys::SKILLS_ACTIVATIONS, |_| ())
        .unwrap()
        .is_none());
    assert!(child.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());

    child.set_local(
        &keys::SKILLS_ACTIVATIONS,
        Arc::new(SkillActivations::default()),
    );
    let updated = child
        .update_local(&keys::SKILLS_ACTIVATIONS, |slot| {
            *slot = Arc::new(slot.with_activated(first.clone()));
            slot.get(&kid("alpha")).cloned()
        })
        .unwrap();
    assert_eq!(updated, Some(Some(first.clone())));
    let grandchild = child.fork();
    assert!(grandchild.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    assert!(root.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    let sibling = root.fork();
    assert!(sibling.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    assert_eq!(keys::SKILLS_SCOPE_POLICY.name(), "skills.scope_policy");
    assert_eq!(keys::SKILLS_ACTIVATIONS.name(), "skills.activations");

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}
    assert_send_sync_static::<SkillActivations>();
    assert_send_sync_static::<SkillScopePolicy>();
    assert_send_sync_static::<SkillActivation>();
}

#[test]
fn activation_service_trait_is_object_safe_and_root_registered() {
    fn assert_send<T: Send>(value: T) {
        drop(value);
    }
    fn origin_name(origin: SkillActivationOrigin) -> &'static str {
        match origin {
            SkillActivationOrigin::ExplicitUser => "user",
            SkillActivationOrigin::ExplicitTool => "tool",
            SkillActivationOrigin::HostConfigured => "host",
        }
    }
    assert_eq!(origin_name(SkillActivationOrigin::ExplicitUser), "user");
    assert_eq!(origin_name(SkillActivationOrigin::ExplicitTool), "tool");
    assert_eq!(origin_name(SkillActivationOrigin::HostConfigured), "host");

    let pinned = activation(
        "alpha",
        "config",
        "v9",
        42,
        SkillActivationOrigin::ExplicitUser,
        1234,
    );
    assert_eq!(pinned.generation, 42);
    assert_eq!(pinned.version, ver("v9"));
    assert_eq!(pinned.source_id, sid("config"));

    let service: Arc<dyn SkillActivationService> = Arc::new(PendingActivationService);
    let root = scope();
    root.register_service::<dyn SkillActivationService>(Arc::clone(&service))
        .unwrap();
    let child = root.fork();
    let resolved = child
        .require_service::<dyn SkillActivationService>()
        .unwrap();
    assert!(Arc::ptr_eq(&service, &resolved));
    let id = kid("alpha");
    assert_send(service.activate(&child, &id, SkillActivationOrigin::ExplicitUser));
    assert_send(service.revoke(&child, &id, SkillOmissionReason::Untrusted));
}

#[test]
fn events_and_hooks_constants_match_contract_and_hook_short_circuits() {
    assert_eq!(topics::SKILLS_CATALOG_UPDATED.name(), "skills.catalog.updated");
    assert_eq!(
        topics::SKILLS_CATALOG_UPDATED.delivery(),
        DeliveryMode::Broadcast
    );
    assert_eq!(topics::SKILLS_ACTIVATED.name(), "skills.activated");
    assert_eq!(topics::SKILLS_ACTIVATED.delivery(), DeliveryMode::Reliable);
    assert_eq!(topics::SKILLS_REVOKED.name(), "skills.revoked");
    assert_eq!(topics::SKILLS_REVOKED.delivery(), DeliveryMode::Reliable);
    assert_eq!(
        hooks::SKILLS_BEFORE_ACTIVATE.name(),
        "skills.before_activate"
    );
    assert_eq!(
        hooks::SKILLS_BEFORE_ACTIVATE.error_policy(),
        HookErrorPolicy::FailFast
    );

    let updated = SkillsCatalogUpdatedEvent {
        source_id: sid("config"),
        generation: 3,
        count: 2,
    };
    assert_eq!(updated.generation, 3);
    let activated = SkillActivatedEvent {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        activation: activation(
            "alpha",
            "config",
            "v1",
            3,
            SkillActivationOrigin::ExplicitUser,
            10,
        ),
    };
    assert_eq!(activated.activation.generation, 3);
    let revoked = SkillRevokedEvent {
        session_id: Some(SessionId::new("session-1")),
        source_id: Some(sid("config")),
        skill_id: Some(kid("alpha")),
        reason: SkillOmissionReason::Revoked,
    };
    assert_eq!(revoked.reason, SkillOmissionReason::Revoked);

    fn short_circuit<'a>(
        _scope: &'a Scope,
        payload: &'a mut SkillActivateHookPayload,
    ) -> BoxFuture<'a, CoreResult<HookOutcome>> {
        payload.deny_reason = Some("denied by test hook".to_string());
        Box::pin(ready::<CoreResult<HookOutcome>>(Ok(
            HookOutcome::ShortCircuit,
        )))
    }

    let scope = scope();
    scope
        .hooks()
        .register(&hooks::SKILLS_BEFORE_ACTIVATE, 0, short_circuit)
        .unwrap();
    assert!(scope
        .hooks()
        .has_handlers(&hooks::SKILLS_BEFORE_ACTIVATE));
    let mut payload = SkillActivateHookPayload {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        metadata: metadata("alpha", "config", true, "v1"),
        origin: SkillActivationOrigin::ExplicitUser,
        deny_reason: None,
    };
    let outcome = block_on(scope.hooks().trigger(
        &hooks::SKILLS_BEFORE_ACTIVATE,
        &scope,
        &mut payload,
    ))
    .unwrap();
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(payload.deny_reason.as_deref(), Some("denied by test hook"));
}

#[test]
fn registry_root_service_is_canonical_across_child_scopes() {
    let root = scope();
    let registry = root.get_or_init_service(|| Arc::new(SkillRegistry::new()));
    let child = root.fork();
    let resolved = child.get_or_init_service(|| Arc::new(SkillRegistry::new()));
    assert!(Arc::ptr_eq(&registry, &resolved));
    let required = child.require_service::<SkillRegistry>().unwrap();
    assert!(Arc::ptr_eq(&registry, &required));
}

#[test]
fn reads_leave_allowed_tools_and_activation_state_unchanged() {
    let root = scope();
    let child = root.fork();
    let context = AgentContextState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: Some(vec!["read".to_string()]),
        role: None,
    };
    child.set_local(&protocol_keys::AGENT_CONTEXT, context.clone());

    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    let mut entry = metadata("alpha", "config", true, "v1");
    entry.allowed_tools = Some(vec!["write".to_string(), "shell".to_string()]);
    registry
        .replace_source(
            &registration,
            1,
            vec![entry],
            4096,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();

    let snapshot = registry.catalog(&child, None).unwrap();
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(
        snapshot.entries[0].allowed_tools,
        Some(vec!["write".to_string(), "shell".to_string()])
    );
    let (meta_generation, meta) = registry.get_metadata(&child, &kid("alpha")).unwrap().unwrap();
    assert_eq!(meta_generation, snapshot.generation);
    assert_eq!(
        meta.allowed_tools,
        Some(vec!["write".to_string(), "shell".to_string()])
    );
    let body = block_on(registry.load_resource(&child, &kid("alpha"), &SkillResourceKind::Body))
        .unwrap()
        .unwrap();
    assert_eq!(body.text, "body");

    // Reads never activate.
    assert!(child.get_local(&keys::SKILLS_ACTIVATIONS).unwrap().is_none());
    assert!(child
        .get_inherited(&keys::SKILLS_ACTIVATIONS)
        .unwrap()
        .is_none());
    assert!(!child
        .hooks()
        .has_handlers(&hooks::SKILLS_BEFORE_ACTIVATE));

    let after = child
        .get_local(&protocol_keys::AGENT_CONTEXT)
        .unwrap()
        .unwrap();
    assert_eq!(after, context);
    assert_eq!(after.allowed_tools, Some(vec!["read".to_string()]));
}

#[test]
fn config_availability_gates_callbacks_and_preserves_sources_across_reenable() {
    let scope = scope();
    let gate = Arc::new(MockGate::new());
    let gate_trait: Arc<dyn SkillTrustGate> = gate.clone();
    scope.register_service::<dyn SkillTrustGate>(gate_trait).unwrap();
    let registry = SkillRegistry::new();
    let config_registration = registry.register_source(sid("config")).unwrap();
    let extension_registration = registry.register_source(sid("extension")).unwrap();
    let config_calls = Arc::new(AtomicUsize::new(0));
    let extension_calls = Arc::new(AtomicUsize::new(0));

    let config_entries = vec![
        metadata("alpha", "config", true, "v1"),
        metadata("dup", "config", true, "v1"),
    ];
    let extension_entries = vec![
        metadata("beta", "extension", true, "v1"),
        metadata("dup", "extension", true, "v1"),
    ];
    registry
        .replace_config_source(
            &config_registration,
            1,
            true,
            config_entries.clone(),
            4096,
            Arc::new(CountingProvider::new(
                Arc::clone(&config_calls),
                "config-body",
            )),
        )
        .unwrap();
    registry
        .replace_source(
            &extension_registration,
            1,
            extension_entries.clone(),
            4096,
            Arc::new(CountingProvider::new(
                Arc::clone(&extension_calls),
                "extension-body",
            )),
        )
        .unwrap();

    let enabled_snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(enabled_snapshot.entries.len(), 2);
    assert_eq!(enabled_snapshot.omitted.len(), 2);
    assert!(gate.calls() > 0);
    let loaded_beta =
        block_on(registry.load_resource(&scope, &kid("beta"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(loaded_beta.text, "extension-body");
    assert_eq!(extension_calls.load(Ordering::SeqCst), 1);

    // Disable atomically with the config source generation.
    registry
        .replace_config_source(
            &config_registration,
            2,
            false,
            config_entries.clone(),
            4096,
            Arc::new(CountingProvider::new(
                Arc::clone(&config_calls),
                "config-body-disabled",
            )),
        )
        .unwrap();

    let gate_calls_before = gate.calls();
    let config_calls_before = config_calls.load(Ordering::SeqCst);
    let extension_calls_before = extension_calls.load(Ordering::SeqCst);
    let disabled_snapshot = registry.catalog(&scope, None).unwrap();
    assert_eq!(disabled_snapshot.generation, enabled_snapshot.generation + 1);
    assert_eq!(disabled_snapshot.configured_char_budget, 4096);
    assert!(disabled_snapshot.entries.is_empty());
    assert!(disabled_snapshot.omitted.is_empty());
    assert_eq!(gate.calls(), gate_calls_before);

    for id in [kid("alpha"), kid("beta"), kid("dup")] {
        let metadata_error = registry.get_metadata(&scope, &id).unwrap_err();
        assert!(matches!(
            metadata_error,
            CoreError::External { ref extension, .. } if extension.as_str() == "skills"
        ));
        let load_error = block_on(registry.load_resource(&scope, &id, &SkillResourceKind::Body))
            .unwrap_err();
        assert!(matches!(
            load_error,
            CoreError::External { ref extension, .. } if extension.as_str() == "skills"
        ));
    }
    assert_eq!(gate.calls(), gate_calls_before);
    assert_eq!(config_calls.load(Ordering::SeqCst), config_calls_before);
    assert_eq!(extension_calls.load(Ordering::SeqCst), extension_calls_before);

    // Independent source publications cannot re-enable the registry.
    let mut updated_extension_entries = extension_entries.clone();
    updated_extension_entries.push(metadata("gamma", "extension", true, "v1"));
    registry
        .replace_source(
            &extension_registration,
            2,
            updated_extension_entries,
            4096,
            Arc::new(CountingProvider::new(
                Arc::clone(&extension_calls),
                "extension-body-2",
            )),
        )
        .unwrap();
    let still_disabled = registry.catalog(&scope, None).unwrap();
    assert!(still_disabled.entries.is_empty());
    assert!(still_disabled.omitted.is_empty());

    // Non-config registrations and invalid candidates cannot change availability.
    let unauthorized = registry
        .replace_config_source(
            &extension_registration,
            3,
            true,
            vec![],
            4096,
            Arc::new(TestProvider::new("unauthorized")),
        )
        .unwrap_err();
    assert!(matches!(
        unauthorized,
        CoreError::External { ref extension, .. } if extension.as_str() == "skills"
    ));
    let duplicate_candidate = registry
        .replace_config_source(
            &config_registration,
            3,
            true,
            vec![
                metadata("alpha", "config", true, "v2"),
                metadata("alpha", "config", true, "v2"),
            ],
            4096,
            Arc::new(TestProvider::new("duplicate")),
        )
        .unwrap_err();
    assert!(matches!(
        duplicate_candidate,
        CoreError::External { ref extension, .. } if extension.as_str() == "skills"
    ));
    assert!(registry.catalog(&scope, None).unwrap().entries.is_empty());

    // Re-enable through the same config publication path restores every preserved source.
    let gate_calls_reenabled = gate.calls();
    registry
        .replace_config_source(
            &config_registration,
            3,
            true,
            config_entries,
            4096,
            Arc::new(CountingProvider::new(
                Arc::clone(&config_calls),
                "config-body-reenabled",
            )),
        )
        .unwrap();
    let reenabled = registry.catalog(&scope, None).unwrap();
    assert_eq!(
        reenabled
            .entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "beta", "gamma"]
    );
    assert_eq!(reenabled.omitted.len(), 2);
    assert!(gate.calls() > gate_calls_reenabled);
    let loaded_beta_again =
        block_on(registry.load_resource(&scope, &kid("gamma"), &SkillResourceKind::Body))
            .unwrap()
            .unwrap();
    assert_eq!(loaded_beta_again.text, "extension-body-2");
    assert_eq!(extension_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn load_resource_rechecks_availability_after_async_load() {
    let scope = scope();
    let registry = Arc::new(SkillRegistry::new());
    let registration = registry.register_source(sid("config")).unwrap();
    let entry = metadata("alpha", "config", true, "v1");
    registry
        .replace_config_source(
            &registration,
            1,
            true,
            vec![entry.clone()],
            4096,
            Arc::new(DisablingProvider {
                registry: Arc::clone(&registry),
                registration: registration.clone(),
                revision: 2,
                entries: vec![entry],
                budget: 4096,
                content: "stale-body".to_string(),
            }),
        )
        .unwrap();

    let error =
        block_on(registry.load_resource(&scope, &kid("alpha"), &SkillResourceKind::Body))
            .unwrap_err();
    assert!(matches!(
        error,
        CoreError::External { ref extension, .. } if extension.as_str() == "skills"
    ));
    let snapshot = registry.catalog(&scope, None).unwrap();
    assert!(snapshot.entries.is_empty());
    assert!(snapshot.omitted.is_empty());
    assert!(registry.get_metadata(&scope, &kid("alpha")).is_err());
}

#[test]
fn disabled_catalog_enforces_effective_empty_envelope_budget() {
    let scope = scope();
    let registry = SkillRegistry::new();
    let registration = registry.register_source(sid("config")).unwrap();
    registry
        .replace_config_source(
            &registration,
            1,
            false,
            Vec::new(),
            usize::MAX,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();

    let empty_len = render_catalog(&[], &[]).chars().count();
    let full = registry.catalog(&scope, None).unwrap();
    assert_eq!(full.configured_char_budget, usize::MAX);
    assert!(full.entries.is_empty());
    assert!(full.omitted.is_empty());

    let capped = registry.catalog(&scope, Some(empty_len)).unwrap();
    assert!(capped.entries.is_empty());
    assert_eq!(capped.generation, full.generation);
    let error = registry.catalog(&scope, Some(empty_len - 1)).unwrap_err();
    assert!(matches!(
        error,
        CoreError::LimitExceeded { ref resource, limit }
            if resource.as_str() == "skills.catalog" && limit == empty_len - 1
    ));

    registry
        .replace_config_source(
            &registration,
            2,
            false,
            Vec::new(),
            empty_len - 1,
            Arc::new(TestProvider::new("body")),
        )
        .unwrap();
    let error = registry.catalog(&scope, None).unwrap_err();
    assert!(matches!(
        error,
        CoreError::LimitExceeded { ref resource, limit }
            if resource.as_str() == "skills.catalog" && limit == empty_len - 1
    ));
}

#[test]
fn manifest_declares_no_extension_metadata_or_forbidden_dependencies() {
    let manifest = include_str!("../Cargo.toml");
    assert!(!manifest.contains("[package.metadata.rcode]"));
    assert!(!manifest.contains("serde"));
    assert!(!manifest.contains("async-trait"));
    assert!(!manifest.contains("tokio"));
    assert!(manifest.contains("rcode-core"));
    assert!(manifest.contains("rcode-protocol"));
}

// ---------------------------------------------------------------------------
// W07: workspace binding, mandatory SkillLiveGate, and global-name precedence
// ---------------------------------------------------------------------------

fn w07_scope(directory: Option<&str>) -> Scope {
    let scope = scope();
    scope.set_local(
        &protocol_keys::SESSION_META,
        rcode_protocol::SessionMeta {
            session_id: SessionId::new("w07-session"),
            title: None,
            directory: directory.map(std::path::PathBuf::from),
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: Default::default(),
        },
    );
    scope
}

fn w07_entry(id: &str, source_id: &str, version: &str, workspace: &str) -> SkillMetadata {
    let mut entry = metadata(id, source_id, true, version);
    entry.source.workspace = Some(std::path::PathBuf::from(workspace));
    entry
}

struct W07LiveGate {
    live: AtomicBool,
    calls: AtomicUsize,
    registry_probe: Option<Arc<SkillRegistry>>,
}

impl W07LiveGate {
    fn new(live: bool) -> Self {
        Self {
            live: AtomicBool::new(live),
            calls: AtomicUsize::new(0),
            registry_probe: None,
        }
    }

    fn probing(live: bool, registry: Arc<SkillRegistry>) -> Self {
        Self {
            live: AtomicBool::new(live),
            calls: AtomicUsize::new(0),
            registry_probe: Some(registry),
        }
    }

    fn set(&self, live: bool) {
        self.live.store(live, Ordering::SeqCst);
    }
}

impl SkillLiveGate for W07LiveGate {
    fn is_live(&self, _scope: &Scope, _source: &SkillSourceRef) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(registry) = &self.registry_probe {
            // Proves the registry mutex is not held while is_live runs (would deadlock otherwise).
            let _ = registry.register_source(sid("w07-lock-probe"));
        }
        self.live.load(Ordering::SeqCst)
    }
}

struct W07RecordingTrustGate {
    registry: Arc<SkillRegistry>,
    checked_sources: Mutex<Vec<String>>,
}

impl W07RecordingTrustGate {
    fn seen(&self, source_id: &str) -> bool {
        self.checked_sources
            .lock()
            .unwrap()
            .iter()
            .any(|seen| seen == source_id)
    }

    fn clear(&self) {
        self.checked_sources.lock().unwrap().clear();
    }
}

impl SkillTrustGate for W07RecordingTrustGate {
    fn check(&self, _scope: &Scope, source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
        // Proves the registry mutex is not held while SkillTrustGate runs.
        let _ = self.registry.register_source(sid("w07-trust-lock-probe"));
        self.checked_sources
            .lock()
            .unwrap()
            .push(source.source_id.as_str().to_string());
        Ok(SkillTrustState::Trusted)
    }
}

fn w07_trust_gate(
    scope: &Scope,
    registry: &Arc<SkillRegistry>,
) -> Arc<W07RecordingTrustGate> {
    let gate = Arc::new(W07RecordingTrustGate {
        registry: Arc::clone(registry),
        checked_sources: Mutex::new(Vec::new()),
    });
    let dyn_gate: Arc<dyn SkillTrustGate> = gate.clone();
    scope.register_service::<dyn SkillTrustGate>(dyn_gate).unwrap();
    gate
}

struct W07FlipOnceProvider {
    gate: Arc<W07LiveGate>,
    flipped: AtomicBool,
    body: String,
}

impl SkillContentProvider for W07FlipOnceProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        if !self.flipped.swap(true, Ordering::SeqCst) {
            self.gate.set(false);
        }
        let content = SkillContent {
            text: self.body.clone(),
            version: entry.version.clone(),
            media_type: "text/markdown",
        };
        Box::pin(ready(Ok(Some(content))))
    }
}

#[test]
fn w07_source_constructors_and_workspace_exact_match_matrix() {
    let constructed = SkillSourceRef::new(sid("w07-src"), SkillSourceKind::Inline, true);
    assert_eq!(constructed.workspace, None);
    assert_eq!(constructed.origin_label, None);
    let bound = constructed.clone().with_workspace("/w07/a");
    assert_eq!(bound.workspace, Some(std::path::PathBuf::from("/w07/a")));

    for with_trust_gate in [false, true] {
        let registry = Arc::new(SkillRegistry::new());
        let trust_gate = if with_trust_gate {
            Some(w07_trust_gate(&scope(), &registry))
        } else {
            None
        };
        // Rebind trust gate onto each scope we create below when enabled.
        let make_scope = |dir: Option<&str>| {
            let s = w07_scope(dir);
            if let Some(gate) = &trust_gate {
                let dyn_gate: Arc<dyn SkillTrustGate> = gate.clone();
                s.register_service::<dyn SkillTrustGate>(dyn_gate).unwrap();
            }
            s
        };

        let global_reg = registry.register_source(sid("config")).unwrap();
        registry
            .replace_source(
                &global_reg,
                1,
                vec![metadata("global-skill", "config", true, "g1")],
                65_536,
                Arc::new(TestProvider::new("global-body")),
            )
            .unwrap();

        let gate_a = Arc::new(W07LiveGate::probing(true, Arc::clone(&registry)));
        let gate_b = Arc::new(W07LiveGate::probing(true, Arc::clone(&registry)));
        let live_a: Arc<dyn SkillLiveGate> = gate_a.clone();
        let live_b: Arc<dyn SkillLiveGate> = gate_b.clone();
        let reg_a = registry
            .register_source_with_live_gate(sid("ws-src-a"), Some(live_a))
            .unwrap();
        let reg_b = registry
            .register_source_with_live_gate(sid("ws-src-b"), Some(live_b))
            .unwrap();
        registry
            .replace_source(
                &reg_a,
                1,
                vec![
                    w07_entry("ws-shared", "ws-src-a", "va", "/w07/a"),
                    w07_entry("ws-a-only", "ws-src-a", "va", "/w07/a"),
                ],
                65_536,
                Arc::new(TestProvider::new("body-a")),
            )
            .unwrap();
        registry
            .replace_source(
                &reg_b,
                1,
                vec![w07_entry("ws-shared", "ws-src-b", "vb", "/w07/b")],
                65_536,
                Arc::new(TestProvider::new("body-b")),
            )
            .unwrap();

        let scope_a = make_scope(Some("/w07/a"));
        let scope_b = make_scope(Some("/w07/b"));
        let scope_none_dir = make_scope(None);
        let scope_no_meta = scope(); // no SESSION_META at all
        let scope_child_dir = make_scope(Some("/w07/a/nested"));

        let catalog_a = registry.catalog(&scope_a, None).unwrap();
        assert!(gate_a.calls.load(Ordering::SeqCst) > 0);
        let ids_a: Vec<&str> = catalog_a.entries.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids_a, vec!["global-skill", "ws-a-only", "ws-shared"]);
        assert!(catalog_a.omitted.is_empty());
        let shared_a = catalog_a
            .entries
            .iter()
            .find(|m| m.id.as_str() == "ws-shared")
            .unwrap();
        assert_eq!(shared_a.source.source_id, sid("ws-src-a"));
        assert_eq!(shared_a.version, ver("va"));
        assert!(!render_catalog(&catalog_a.entries, &catalog_a.omitted).contains("/w07/a"));

        let catalog_b = registry.catalog(&scope_b, None).unwrap();
        let ids_b: Vec<&str> = catalog_b.entries.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids_b, vec!["global-skill", "ws-shared"]);
        assert!(catalog_b.omitted.is_empty());
        let shared_b = catalog_b
            .entries
            .iter()
            .find(|m| m.id.as_str() == "ws-shared")
            .unwrap();
        assert_eq!(shared_b.source.source_id, sid("ws-src-b"));
        assert_eq!(shared_b.version, ver("vb"));

        for other in [&scope_none_dir, &scope_no_meta, &scope_child_dir] {
            let snap = registry.catalog(other, None).unwrap();
            let ids: Vec<&str> = snap.entries.iter().map(|m| m.id.as_str()).collect();
            assert_eq!(ids, vec!["global-skill"]);
            assert!(snap.omitted.is_empty());
        }

        if let Some(gate) = &trust_gate {
            gate.clear();
        }
        assert_eq!(
            registry.get_metadata(&scope_b, &kid("ws-a-only")).unwrap(),
            None
        );
        let cross_load = block_on(registry.load_resource(
            &scope_b,
            &kid("ws-a-only"),
            &SkillResourceKind::Body,
        ));
        assert!(!matches!(cross_load, Ok(Some(_))));
        let loaded_b = block_on(registry.load_resource(
            &scope_b,
            &kid("ws-shared"),
            &SkillResourceKind::Body,
        ))
        .unwrap()
        .unwrap();
        assert_eq!(loaded_b.text, "body-b");
        assert_eq!(loaded_b.version, ver("vb"));
        if let Some(gate) = &trust_gate {
            // Cross-workspace and exact-mismatch checks never reach SkillTrustGate for ws-src-a.
            assert!(!gate.seen("ws-src-a"));
        }
    }
}

#[test]
fn w07_global_literal_ws_precedence_both_orders_and_global_removal() {
    for global_first in [true, false] {
        let registry = Arc::new(SkillRegistry::new());
        let scope_a = w07_scope(Some("/w07/a"));
        let trust_gate = w07_trust_gate(&scope_a, &registry);
        trust_gate.clear();

        let live: Arc<dyn SkillLiveGate> = Arc::new(W07LiveGate::new(true));
        let project_reg = registry
            .register_source_with_live_gate(sid("ws-proj-a"), Some(live))
            .unwrap();
        let global_reg = registry.register_source(sid("config")).unwrap();

        let project_entries = vec![
            w07_entry("ws-x", "ws-proj-a", "pv1", "/w07/a"),
            w07_entry("ws-y", "ws-proj-a", "pv1", "/w07/a"),
        ];
        let global_entries = vec![metadata("ws-x", "config", true, "gv1")];

        if global_first {
            registry
                .replace_source(
                    &global_reg,
                    1,
                    global_entries.clone(),
                    65_536,
                    Arc::new(TestProvider::new("global-body")),
                )
                .unwrap();
            registry
                .replace_source(
                    &project_reg,
                    1,
                    project_entries.clone(),
                    65_536,
                    Arc::new(TestProvider::new("project-body")),
                )
                .unwrap();
        } else {
            registry
                .replace_source(
                    &project_reg,
                    1,
                    project_entries.clone(),
                    65_536,
                    Arc::new(TestProvider::new("project-body")),
                )
                .unwrap();
            registry
                .replace_source(
                    &global_reg,
                    1,
                    global_entries.clone(),
                    65_536,
                    Arc::new(TestProvider::new("global-body")),
                )
                .unwrap();
        }

        let catalog = registry.catalog(&scope_a, None).unwrap();
        let wx_items: Vec<&SkillMetadata> = catalog
            .entries
            .iter()
            .filter(|m| m.id.as_str() == "ws-x")
            .collect();
        assert_eq!(wx_items.len(), 1);
        assert_eq!(wx_items[0].source.source_id, sid("config"));
        assert!(catalog.entries.iter().any(|m| m.id.as_str() == "ws-y"));
        assert!(catalog.omitted.is_empty());

        let (generation, direct) = registry
            .get_metadata(&scope_a, &kid("ws-x"))
            .unwrap()
            .unwrap();
        assert_eq!(direct.source.source_id, sid("config"));
        assert_eq!(generation, catalog.generation);
        let body = block_on(registry.load_resource(
            &scope_a,
            &kid("ws-x"),
            &SkillResourceKind::Body,
        ))
        .unwrap()
        .unwrap();
        assert_eq!(body.text, "global-body");

        // Global literal ws-x disappears: project ws-x cleanly resolves (and survives project republish).
        registry
            .replace_source(
                &global_reg,
                2,
                Vec::new(),
                65_536,
                Arc::new(TestProvider::new("global-body")),
            )
            .unwrap();
        let (_, after_removal) = registry
            .get_metadata(&scope_a, &kid("ws-x"))
            .unwrap()
            .unwrap();
        assert_eq!(after_removal.source.source_id, sid("ws-proj-a"));
        registry
            .replace_source(
                &project_reg,
                2,
                project_entries,
                65_536,
                Arc::new(TestProvider::new("project-body")),
            )
            .unwrap();
        let catalog_after = registry.catalog(&scope_a, None).unwrap();
        let after_items: Vec<&SkillMetadata> = catalog_after
            .entries
            .iter()
            .filter(|m| m.id.as_str() == "ws-x")
            .collect();
        assert_eq!(after_items.len(), 1);
        assert_eq!(after_items[0].source.source_id, sid("ws-proj-a"));
        assert!(catalog_after.omitted.is_empty());
        assert!(trust_gate.seen("config"));
    }
}

#[test]
fn w07_live_gate_missing_or_flipped_hides_and_unblocks_peer_collisions() {
    let registry = Arc::new(SkillRegistry::new());
    let scope_a = w07_scope(Some("/w07/a"));
    let trust_gate = w07_trust_gate(&scope_a, &registry);

    // Global skills without a gate are unaffected throughout.
    let global_reg = registry.register_source(sid("config")).unwrap();
    registry
        .replace_source(
            &global_reg,
            1,
            vec![metadata("global-keep", "config", true, "g1")],
            65_536,
            Arc::new(TestProvider::new("global-body")),
        )
        .unwrap();

    // (b) Workspace source via plain register_source has NO live gate: never disclosed or colliding.
    let ungated_reg = registry.register_source(sid("ws-ungated")).unwrap();
    registry
        .replace_source(
            &ungated_reg,
            1,
            vec![
                w07_entry("ws-ungated-only", "ws-ungated", "u1", "/w07/a"),
                w07_entry("ws-dup", "ws-ungated", "u1", "/w07/a"),
            ],
            65_536,
            Arc::new(TestProvider::new("ungated-body")),
        )
        .unwrap();
    assert_eq!(
        registry.get_metadata(&scope_a, &kid("ws-ungated-only")).unwrap(),
        None
    );
    assert!(!matches!(
        block_on(registry.load_resource(
            &scope_a,
            &kid("ws-ungated-only"),
            &SkillResourceKind::Body,
        )),
        Ok(Some(_))
    ));

    // Two live workspace peers collide on ws-dup until one peer's live gate flips false.
    let gate1 = Arc::new(W07LiveGate::probing(true, Arc::clone(&registry)));
    let gate2 = Arc::new(W07LiveGate::probing(true, Arc::clone(&registry)));
    let live1: Arc<dyn SkillLiveGate> = gate1.clone();
    let live2: Arc<dyn SkillLiveGate> = gate2.clone();
    let peer1 = registry
        .register_source_with_live_gate(sid("ws-peer1"), Some(live1))
        .unwrap();
    let peer2 = registry
        .register_source_with_live_gate(sid("ws-peer2"), Some(live2))
        .unwrap();
    registry
        .replace_source(
            &peer1,
            1,
            vec![w07_entry("ws-dup", "ws-peer1", "p1", "/w07/a")],
            65_536,
            Arc::new(TestProvider::new("peer1-body")),
        )
        .unwrap();
    registry
        .replace_source(
            &peer2,
            1,
            vec![w07_entry("ws-dup", "ws-peer2", "p2", "/w07/a")],
            65_536,
            Arc::new(TestProvider::new("peer2-body")),
        )
        .unwrap();

    let collided = registry.catalog(&scope_a, None).unwrap();
    assert!(!collided.entries.iter().any(|m| m.id.as_str() == "ws-dup"));
    assert_eq!(collided.omitted.len(), 2);
    assert!(collided
        .omitted
        .iter()
        .all(|d| d.reason == SkillOmissionReason::AmbiguousId));
    assert!(registry.get_metadata(&scope_a, &kid("ws-dup")).is_err());
    assert!(block_on(registry.load_resource(
        &scope_a,
        &kid("ws-dup"),
        &SkillResourceKind::Body,
    ))
    .is_err());
    assert!(!trust_gate.seen("ws-ungated"));

    trust_gate.clear();
    gate2.set(false);
    let unblocked = registry.catalog(&scope_a, None).unwrap();
    let dup_items: Vec<&SkillMetadata> = unblocked
        .entries
        .iter()
        .filter(|m| m.id.as_str() == "ws-dup")
        .collect();
    assert_eq!(dup_items.len(), 1);
    assert_eq!(dup_items[0].source.source_id, sid("ws-peer1"));
    assert!(unblocked
        .omitted
        .iter()
        .all(|d| d.reason != SkillOmissionReason::AmbiguousId));
    assert!(unblocked.omitted.iter().all(|d| {
        d.source_id.as_ref() != Some(&sid("ws-peer2"))
    }));
    let (_, meta) = registry.get_metadata(&scope_a, &kid("ws-dup")).unwrap().unwrap();
    assert_eq!(meta.source.source_id, sid("ws-peer1"));
    assert!(!trust_gate.seen("ws-peer2"));

    gate2.set(true);
    assert!(registry.get_metadata(&scope_a, &kid("ws-dup")).is_err());
    assert_eq!(
        registry.catalog(&scope_a, None).unwrap().omitted.len(),
        2
    );

    // A global (workspace == None) source with a bound live gate also evaluates that gate.
    let global_gate = Arc::new(W07LiveGate::new(true));
    let global_live: Arc<dyn SkillLiveGate> = global_gate.clone();
    let gated_global_reg = registry
        .register_source_with_live_gate(sid("global-gated"), Some(global_live))
        .unwrap();
    registry
        .replace_source(
            &gated_global_reg,
            1,
            vec![metadata("global-gated-skill", "global-gated", true, "gg1")],
            65_536,
            Arc::new(TestProvider::new("global-gated-body")),
        )
        .unwrap();
    assert!(registry
        .get_metadata(&scope_a, &kid("global-gated-skill"))
        .unwrap()
        .is_some());
    global_gate.set(false);
    assert!(registry
        .catalog(&scope_a, None)
        .unwrap()
        .entries
        .iter()
        .all(|m| m.id.as_str() != "global-gated-skill"));
    assert_eq!(
        registry
            .get_metadata(&scope_a, &kid("global-gated-skill"))
            .unwrap(),
        None
    );
    global_gate.set(true);
    assert!(registry
        .get_metadata(&scope_a, &kid("global-gated-skill"))
        .unwrap()
        .is_some());

    // (c) In-flight load flips its own live gate false before returning bytes: stale body discarded.
    let inflight_gate = Arc::new(W07LiveGate::probing(true, Arc::clone(&registry)));
    let inflight_live: Arc<dyn SkillLiveGate> = inflight_gate.clone();
    let inflight_reg = registry
        .register_source_with_live_gate(sid("ws-inflight"), Some(inflight_live))
        .unwrap();
    registry
        .replace_source(
            &inflight_reg,
            1,
            vec![w07_entry("ws-inflight-skill", "ws-inflight", "i1", "/w07/a")],
            65_536,
            Arc::new(W07FlipOnceProvider {
                gate: Arc::clone(&inflight_gate),
                flipped: AtomicBool::new(false),
                body: "stale-inflight-body".to_string(),
            }),
        )
        .unwrap();
    assert!(block_on(registry.load_resource(
        &scope_a,
        &kid("ws-inflight-skill"),
        &SkillResourceKind::Body,
    ))
    .is_err());
    assert!(!registry
        .catalog(&scope_a, None)
        .unwrap()
        .entries
        .iter()
        .any(|m| m.id.as_str() == "ws-inflight-skill"));
    assert_eq!(
        registry
            .get_metadata(&scope_a, &kid("ws-inflight-skill"))
            .unwrap(),
        None
    );
    inflight_gate.set(true);
    let restored = block_on(registry.load_resource(
        &scope_a,
        &kid("ws-inflight-skill"),
        &SkillResourceKind::Body,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(restored.text, "stale-inflight-body");

    // Global skill remained continuously available across every workspace gate flip.
    let global_body = block_on(registry.load_resource(
        &scope_a,
        &kid("global-keep"),
        &SkillResourceKind::Body,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(global_body.text, "global-body");
}
