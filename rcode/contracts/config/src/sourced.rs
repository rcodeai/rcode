//! Scoped sourced reads, origin, lease, and subscription contracts (`CQC-API-05`).

use crate::{
    Disclosure, FieldPath, FieldSourceEvidence, PresentationEvidence, PresentationMetadata,
    PresentationView, SourceFlags,
};
use rcode_core::ConfigSnapshot;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

/// Lookup target for a sourced configuration read (`CQC-API-05`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ConfigScope {
    #[default]
    Global,
    Workspace { canonical_cwd: PathBuf },
}

/// Selectable source layer of a sourced read (`CQC-API-05`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigSourceLayer {
    Global,
    ProjectShared,
    ProjectLocal,
}

/// Input for constructing one detached, snapshot-bound sourced read (`CQC-API-05`).
#[derive(Clone)]
pub struct SourcedConfigReadInput {
    pub scope: ConfigScope,
    pub snapshot: Arc<ConfigSnapshot>,
    pub global_layer: Option<Arc<ConfigSnapshot>>,
    pub project_shared: Option<Arc<ConfigSnapshot>>,
    pub project_local: Option<Arc<ConfigSnapshot>>,
    pub aggregate_source: Disclosure<SourceFlags>,
    pub field_sources: Vec<FieldSourceEvidence>,
    pub trust_generation: Option<u64>,
    pub global_fallback: bool,
}

/// Pure value snapshot plus provenance bound to that exact `Arc<ConfigSnapshot>` (`CQC-API-05`).
pub struct SourcedConfigRead {
    scope: ConfigScope,
    snapshot: Arc<ConfigSnapshot>,
    global_layer: Option<Arc<ConfigSnapshot>>,
    project_shared: Option<Arc<ConfigSnapshot>>,
    project_local: Option<Arc<ConfigSnapshot>>,
    aggregate_source: Disclosure<SourceFlags>,
    field_sources: Vec<FieldSourceEvidence>,
    trust_generation: Option<u64>,
    global_fallback: bool,
}

impl SourcedConfigRead {
    pub fn from_input(input: SourcedConfigReadInput) -> Self {
        let global_fallback =
            input.global_fallback && !matches!(input.scope, ConfigScope::Global);
        Self {
            scope: input.scope,
            snapshot: input.snapshot,
            global_layer: input.global_layer,
            project_shared: input.project_shared,
            project_local: input.project_local,
            aggregate_source: input.aggregate_source,
            field_sources: input.field_sources,
            trust_generation: input.trust_generation,
            global_fallback,
        }
    }

    pub fn scope(&self) -> &ConfigScope {
        &self.scope
    }

    pub fn snapshot(&self) -> &Arc<ConfigSnapshot> {
        &self.snapshot
    }

    pub fn layer_snapshot(&self, layer: ConfigSourceLayer) -> Option<Arc<ConfigSnapshot>> {
        match layer {
            ConfigSourceLayer::Global => self.global_layer.clone(),
            ConfigSourceLayer::ProjectShared => self.project_shared.clone(),
            ConfigSourceLayer::ProjectLocal => self.project_local.clone(),
        }
    }

    pub fn origin(&self) -> Disclosure<crate::EffectiveOrigin> {
        match self.aggregate_source {
            Disclosure::Known(flags) => {
                Disclosure::Known(flags.effective_origin())
            }
            Disclosure::Withheld => Disclosure::Withheld,
        }
    }

    pub fn field_source(&self, path: &FieldPath) -> Disclosure<SourceFlags> {
        if matches!(self.aggregate_source, Disclosure::Withheld) {
            return Disclosure::Withheld;
        }
        self.field_sources
            .iter()
            .find(|evidence| evidence.path == *path)
            .map_or(Disclosure::Withheld, |evidence| {
                Disclosure::Known(evidence.source)
            })
    }

    pub fn evidence_for(&self, metadata: &PresentationMetadata) -> PresentationEvidence {
        if matches!(self.aggregate_source, Disclosure::Withheld) {
            return PresentationEvidence::unknown();
        }
        PresentationEvidence::from_member_selection(
            Arc::clone(&self.snapshot),
            metadata,
            PresentationView::Effective,
            self.field_sources.clone(),
            None,
        )
    }

    pub fn trust_generation(&self) -> Option<u64> {
        self.trust_generation
    }

    pub fn is_global_fallback(&self) -> bool {
        self.global_fallback
    }
}

pub type WorkspaceLeaseFuture<'a> =
    Pin<Box<dyn Future<Output = Option<WorkspaceProjectionLease>> + Send + 'a>>;
pub type WorkspaceRevisionFuture<'a> =
    Pin<Box<dyn Future<Output = u64> + Send + 'a>>;

/// Loader- or test-double-owned source behind workspace leases and subscriptions (`CQC-API-05`).
pub trait WorkspaceProjectionSource: Send + Sync {
    fn read(&self) -> Option<Arc<SourcedConfigRead>>;
    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>);
    fn current_revision(&self) -> u64;
    fn changed(&self) -> WorkspaceRevisionFuture<'_>;
    fn release_lease(&self);
}

/// Non-clone reference to one active workspace projection; releases exactly once (`CQC-API-05`).
pub struct WorkspaceProjectionLease {
    canonical_cwd: PathBuf,
    source: Option<Arc<dyn WorkspaceProjectionSource>>,
}

impl WorkspaceProjectionLease {
    pub fn from_source(canonical_cwd: PathBuf, source: Arc<dyn WorkspaceProjectionSource>) -> Self {
        Self { canonical_cwd, source: Some(source) }
    }

    pub fn canonical_cwd(&self) -> &Path {
        &self.canonical_cwd
    }

    pub fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.source.as_ref()?.read()
    }

    pub fn subscribe(&self) -> WorkspaceProjectionSubscription {
        WorkspaceProjectionSubscription::from_source(
            Arc::clone(self.source.as_ref().expect("lease source present until release")),
        )
    }

    pub fn release(mut self) {
        self.release_once();
    }

    fn release_once(&mut self) {
        if let Some(source) = self.source.take() {
            source.release_lease();
        }
    }
}

impl Drop for WorkspaceProjectionLease {
    fn drop(&mut self) {
        self.release_once();
    }
}

/// Level-triggered subscription cursor over a workspace projection (`CQC-API-05`).
pub struct WorkspaceProjectionSubscription {
    source: Arc<dyn WorkspaceProjectionSource>,
    last_observed: std::cell::Cell<Option<u64>>,
}

impl WorkspaceProjectionSubscription {
    pub fn from_source(source: Arc<dyn WorkspaceProjectionSource>) -> Self {
        Self { source, last_observed: std::cell::Cell::new(None) }
    }

    pub fn current_revision(&self) -> u64 {
        self.source.current_revision()
    }

    pub fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let (revision, read) = self.source.snapshot_read();
        self.last_observed.set(Some(revision));
        (revision, read)
    }

    pub fn changed(&mut self) -> WorkspaceRevisionFuture<'_> {
        Box::pin(async move {
            loop {
                // Read the atomic pair so revision and value identity always describe one publication.
                let (revision, current) = self.source.snapshot_read();
                let caught_up = self
                    .last_observed
                    .get()
                    .map_or(true, |last| revision > last);
                // A terminal/unpublished `(revision, None)` pair is immediately observable on every
                // `changed()` call, so consumers never hang or busy-loop after release.
                if caught_up || current.is_none() {
                    self.last_observed.set(Some(revision));
                    return revision;
                }

                let waiter = self.source.changed();
                // Close the check-then-wait window: if a publication landed while creating `waiter`,
                // drop it and re-read rather than waiting for a later edge.
                let (recheck_revision, recheck_read) = self.source.snapshot_read();
                if recheck_revision != revision || recheck_read.is_none() {
                    drop(waiter);
                    continue;
                }
                waiter.await;
            }
        })
    }
}

/// Root read service registered by Loader; absent without Loader (`CQC-API-05`).
pub trait SourcedConfigReader: Send + Sync + 'static {
    fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>>;
    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a>;
    fn subscribe_workspace(&self, canonical_cwd: &Path) -> Option<WorkspaceProjectionSubscription>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::presentation::{
        ConfigPresentationPayload, EffectiveOrigin, PresentationInput, PresentationRequest,
    };
    use crate::{
        ApplyTiming, BindingGraph, BindingRegistry, DisclosurePolicy, FactDeclaration, FactKey,
        FieldAbsent, FieldDeclaration, FieldKey, FieldNull, OwnerDeclaration, PartialSection,
        PersistenceSensitivity, PresentationDeclaration, PresentationKey, PresentationMetadata,
        PresentationView, RestartDeclaration, SectionAbsent, SectionNull, UnknownFields,
    };
    use std::future::poll_fn;
    use std::sync::{Mutex, MutexGuard};
    use std::task::{Context, Poll, Wake, Waker};

    const VALUE_PATH: FieldPath = FieldPath::new(&["sourced_test", "value"]);
    const RESTART_FIELD_PATH: FieldPath = FieldPath::new(&["sourced_test", "restart_value"]);

    fn compute_value(
        _: &crate::Candidate<'_>,
        _: &crate::DeclaredInputs<'_>,
    ) -> rcode_core::CoreResult<u32> {
        Ok(1)
    }

    fn compare_equal(
        _: &rcode_core::ConfigDocument,
        _: &rcode_core::ConfigDocument,
        _: &rcode_core::ConfigPath,
    ) -> rcode_core::CoreResult<bool> {
        Ok(true)
    }

    struct MetadataFixture {
        graph: BindingGraph,
        value: PresentationMetadata,
        restart: PresentationMetadata,
    }

    fn metadata_fixture() -> MetadataFixture {
        let registry = BindingRegistry::new();
        let value_fact = FactKey::<u32>::new("sourced_test.value");
        let restart_fact = FactKey::<u32>::new("sourced_test.restart_value");
        let value_key = PresentationKey::new("sourced_test.value", VALUE_PATH);
        let restart_key =
            PresentationKey::new("sourced_test.restart_value", RESTART_FIELD_PATH);
        let owner = registry.register_owner(OwnerDeclaration::new(
            "sourced_test",
            "sourced_test",
            "sourced_test.validate",
            SectionAbsent::Defaults,
            SectionNull::Reject,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                FieldDeclaration::new(
                    FieldKey::new("value"),
                    VALUE_PATH,
                    value_fact.id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    FieldKey::new("restart_value"),
                    RESTART_FIELD_PATH,
                    restart_fact.id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Restart,
                    Some(RestartDeclaration {
                        path: RESTART_FIELD_PATH,
                        comparator_id: "sourced_test.restart_eq",
                        comparator: compare_equal,
                    }),
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        owner
            .register_fact(FactDeclaration::new(
                value_fact,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                compute_value,
            ))
            .unwrap();
        owner
            .register_fact(FactDeclaration::new(
                restart_fact,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                compute_value,
            ))
            .unwrap();
        owner
            .register_presentation(PresentationDeclaration::new(
                value_key,
                "show sourced value",
                [value_fact.id()],
                [],
            ))
            .unwrap();
        owner
            .register_presentation(PresentationDeclaration::new(
                restart_key,
                "show sourced restart value",
                [restart_fact.id()],
                [],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();
        let value = graph.presentation_metadata(&value_key).unwrap().clone();
        let restart = graph.presentation_metadata(&restart_key).unwrap().clone();
        MetadataFixture { graph, value, restart }
    }

    fn detached(label: &str, version: u64) -> Arc<ConfigSnapshot> {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(
            "label".to_string(),
            rcode_core::ConfigValue::String(label.to_string()),
        );
        ConfigSnapshot::detached(document, version, version * 10)
    }

    fn sourced_input(
        scope: ConfigScope,
        snapshot: &Arc<ConfigSnapshot>,
    ) -> SourcedConfigReadInput {
        SourcedConfigReadInput {
            scope,
            snapshot: Arc::clone(snapshot),
            global_layer: None,
            project_shared: None,
            project_local: None,
            aggregate_source: Disclosure::Known(SourceFlags::default()),
            field_sources: Vec::new(),
            trust_generation: None,
            global_fallback: false,
        }
    }

    fn payload_evidence_source(
        graph: &BindingGraph,
        metadata: &PresentationMetadata,
        snapshot: &Arc<ConfigSnapshot>,
        evidence: PresentationEvidence,
        path: &FieldPath,
    ) -> Disclosure<SourceFlags> {
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: metadata.clone(),
        };
        let payload = ConfigPresentationPayload::new(request, input, graph.clone()).unwrap();
        let field = metadata
            .field_closure()
            .iter()
            .find(|field| field.path() == path)
            .expect("field in verified closure");
        payload.evidence().source(field)
    }

    #[test]
    fn sourced_read_layers_origin_and_fallback() {
        let cwd = PathBuf::from("/tmp/ws");
        assert_eq!(ConfigScope::default(), ConfigScope::Global);

        let snapshot = detached("merged", 11);
        let global_layer = detached("global", 12);
        let shared = detached("shared", 13);
        let local = detached("local", 14);
        let mut input = sourced_input(
            ConfigScope::Workspace { canonical_cwd: cwd.clone() },
            &snapshot,
        );
        input.global_layer = Some(Arc::clone(&global_layer));
        input.project_shared = Some(Arc::clone(&shared));
        input.project_local = Some(Arc::clone(&local));
        input.aggregate_source = Disclosure::Known(SourceFlags {
            project_shared_file: true,
            ..Default::default()
        });
        input.trust_generation = Some(9);
        input.global_fallback = true;
        let read = SourcedConfigRead::from_input(input);

        assert_eq!(read.scope(), &ConfigScope::Workspace { canonical_cwd: cwd });
        assert!(Arc::ptr_eq(read.snapshot(), &snapshot));
        assert!(Arc::ptr_eq(
            &read.layer_snapshot(ConfigSourceLayer::Global).unwrap(),
            &global_layer,
        ));
        assert!(Arc::ptr_eq(
            &read.layer_snapshot(ConfigSourceLayer::ProjectShared).unwrap(),
            &shared,
        ));
        assert!(Arc::ptr_eq(
            &read.layer_snapshot(ConfigSourceLayer::ProjectLocal).unwrap(),
            &local,
        ));
        assert_eq!(
            read.origin(),
            Disclosure::Known(EffectiveOrigin::Workspace),
        );
        assert_eq!(read.trust_generation(), Some(9));
        assert!(read.is_global_fallback());

        let cases = [
            (SourceFlags::default(), EffectiveOrigin::Global),
            (SourceFlags { built_in_default: true, ..Default::default() }, EffectiveOrigin::Global),
            (SourceFlags { file: true, ..Default::default() }, EffectiveOrigin::Global),
            (SourceFlags { preset_default: true, ..Default::default() }, EffectiveOrigin::Global),
            (SourceFlags { project_local_extension: true, ..Default::default() }, EffectiveOrigin::Workspace),
            (SourceFlags { project_shared_extension: true, file: true, ..Default::default() }, EffectiveOrigin::Mixed),
            (SourceFlags { project_local_file: true, environment_override: true, ..Default::default() }, EffectiveOrigin::Mixed),
        ];
        for (flags, expected) in cases {
            let mut input = sourced_input(ConfigScope::Global, &snapshot);
            input.aggregate_source = Disclosure::Known(flags);
            let read = SourcedConfigRead::from_input(input);
            assert_eq!(read.origin(), Disclosure::Known(expected));
            assert!(!read.is_global_fallback());
            assert!(read.layer_snapshot(ConfigSourceLayer::ProjectShared).is_none());
        }

        let mut global_fallback = sourced_input(ConfigScope::Global, &snapshot);
        global_fallback.global_fallback = true;
        assert!(!SourcedConfigRead::from_input(global_fallback).is_global_fallback());
    }

    #[test]
    fn sourced_read_field_source_and_withheld_aggregate() {
        let snapshot = detached("merged", 1);
        let flags = SourceFlags { project_shared_file: true, file: false, ..Default::default() };
        let mut input = sourced_input(ConfigScope::Global, &snapshot);
        input.field_sources = vec![FieldSourceEvidence { path: VALUE_PATH, source: flags }];
        input.aggregate_source = Disclosure::Known(SourceFlags { project_shared_file: true, ..Default::default() });
        let read = SourcedConfigRead::from_input(input);
        assert_eq!(read.field_source(&VALUE_PATH), Disclosure::Known(flags));
        assert_eq!(
            read.field_source(&FieldPath::new(&["sourced_test"])),
            Disclosure::Withheld,
        );
        assert_eq!(
            read.field_source(&FieldPath::new(&["sourced_test", "value", "child"])),
            Disclosure::Withheld,
        );

        let mut withheld = sourced_input(ConfigScope::Global, &snapshot);
        withheld.field_sources = vec![FieldSourceEvidence { path: VALUE_PATH, source: flags }];
        withheld.aggregate_source = Disclosure::Withheld;
        let withheld_read = SourcedConfigRead::from_input(withheld);
        assert_eq!(withheld_read.origin(), Disclosure::Withheld);
        assert_eq!(withheld_read.field_source(&VALUE_PATH), Disclosure::Withheld);

        let fixture = metadata_fixture();
        assert_eq!(
            payload_evidence_source(
                &fixture.graph,
                &fixture.value,
                &snapshot,
                withheld_read.evidence_for(&fixture.value),
                &VALUE_PATH,
            ),
            Disclosure::Withheld,
        );
    }

    #[test]
    fn project_temporary_evidence_preserves_temp_flags_and_snapshot_binding() {
        let snapshot = detached("project-merged", 9);
        let other_snapshot = detached("other-project-merged", 9);
        let shared_flags = SourceFlags {
            project_shared_temporary_overlay: true,
            ..Default::default()
        };
        let local_flags = SourceFlags {
            project_local_temporary_overlay: true,
            ..Default::default()
        };
        assert!(!shared_flags.temporary_overlay);
        assert!(!local_flags.temporary_overlay);
        let aggregate = shared_flags.union(local_flags);
        let mut input = sourced_input(
            ConfigScope::Workspace { canonical_cwd: "/workspace/a".into() },
            &snapshot,
        );
        input.field_sources = vec![FieldSourceEvidence { path: VALUE_PATH, source: aggregate }];
        input.aggregate_source = Disclosure::Known(aggregate);
        let read = SourcedConfigRead::from_input(input);
        assert_eq!(read.origin(), Disclosure::Known(EffectiveOrigin::Workspace));
        assert_eq!(read.field_source(&VALUE_PATH), Disclosure::Known(aggregate));
        let fixture = metadata_fixture();
        assert_eq!(
            payload_evidence_source(
                &fixture.graph,
                &fixture.value,
                &snapshot,
                read.evidence_for(&fixture.value),
                &VALUE_PATH,
            ),
            Disclosure::Known(aggregate),
        );
        assert_eq!(
            payload_evidence_source(
                &fixture.graph,
                &fixture.value,
                &other_snapshot,
                read.evidence_for(&fixture.value),
                &VALUE_PATH,
            ),
            Disclosure::Withheld,
        );
    }

    #[test]
    fn sourced_read_evidence_binds_exact_snapshot_and_withholds_pending() {
        let snapshot = detached("selected", 4);
        let other_snapshot = detached("other", 4);
        let flags = SourceFlags { project_local_file: true, ..Default::default() };
        let mut input = sourced_input(ConfigScope::Global, &snapshot);
        input.field_sources = vec![
            FieldSourceEvidence { path: VALUE_PATH, source: flags },
            FieldSourceEvidence { path: RESTART_FIELD_PATH, source: flags },
        ];
        let read = SourcedConfigRead::from_input(input);
        let fixture = metadata_fixture();

        assert_eq!(
            payload_evidence_source(
                &fixture.graph,
                &fixture.value,
                &snapshot,
                read.evidence_for(&fixture.value),
                &VALUE_PATH,
            ),
            Disclosure::Known(flags),
        );
        // Evidence built from this read cannot authorize a different `Arc<ConfigSnapshot>`.
        assert_eq!(
            payload_evidence_source(
                &fixture.graph,
                &fixture.value,
                &other_snapshot,
                read.evidence_for(&fixture.value),
                &VALUE_PATH,
            ),
            Disclosure::Withheld,
        );

        // With no Core admission observation, a restart field never claims pending provenance.
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            read.evidence_for(&fixture.restart),
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: fixture.restart.clone(),
        };
        let payload =
            ConfigPresentationPayload::new(request, input, fixture.graph.clone()).unwrap();
        assert_eq!(payload.evidence().pending(), Disclosure::Withheld);
    }

    struct TestSourceState {
        revision: u64,
        read: Option<Arc<SourcedConfigRead>>,
        refs: usize,
        release_lease_calls: usize,
        wakers: Vec<Waker>,
    }

    struct TestProjectionSource {
        state: Mutex<TestSourceState>,
        changed_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl TestProjectionSource {
        fn new(read: Option<Arc<SourcedConfigRead>>) -> Self {
            Self {
                state: Mutex::new(TestSourceState {
                    revision: 1,
                    read,
                    refs: 0,
                    release_lease_calls: 0,
                    wakers: Vec::new(),
                }),
                changed_hook: Mutex::new(None),
            }
        }

        fn lock_state(&self) -> MutexGuard<'_, TestSourceState> {
            self.state.lock().unwrap_or_else(|poison| poison.into_inner())
        }

        fn publish(&self, read: Option<Arc<SourcedConfigRead>>) {
            let wakers = {
                let mut state = self.lock_state();
                state.revision += 1;
                state.read = read;
                std::mem::take(&mut state.wakers)
            };
            for waker in wakers {
                waker.wake();
            }
        }

        fn acquire(self: &Arc<Self>, cwd: &Path) -> WorkspaceProjectionLease {
            self.lock_state().refs += 1;
            WorkspaceProjectionLease::from_source(cwd.to_path_buf(), Arc::clone(self) as Arc<dyn WorkspaceProjectionSource>)
        }
    }

    impl WorkspaceProjectionSource for TestProjectionSource {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            self.lock_state().read.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            let state = self.lock_state();
            (state.revision, state.read.clone())
        }

        fn current_revision(&self) -> u64 {
            self.lock_state().revision
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            let hook = self.changed_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            let observed = self.current_revision();
            Box::pin(poll_fn(move |cx| {
                let mut state = self.lock_state();
                if state.revision != observed || state.read.is_none() {
                    Poll::Ready(state.revision)
                } else {
                    state.wakers.push(cx.waker().clone());
                    Poll::Pending
                }
            }))
        }

        fn release_lease(&self) {
            let wakers = {
                let mut state = self.lock_state();
                state.release_lease_calls += 1;
                state.refs = state.refs.saturating_sub(1);
                if state.refs == 0 && state.read.is_some() {
                    state.revision += 1;
                    state.read = None;
                }
                std::mem::take(&mut state.wakers)
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }

    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn poll_revision(future: &mut WorkspaceRevisionFuture<'_>) -> Poll<u64> {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        future.as_mut().poll(&mut context)
    }

    fn ready_revision(future: WorkspaceRevisionFuture<'_>) -> u64 {
        let mut future = future;
        match poll_revision(&mut future) {
            Poll::Ready(revision) => revision,
            Poll::Pending => panic!("expected immediately ready revision future"),
        }
    }

    #[test]
    fn workspace_lease_drop_and_release_release_exactly_once() {
        let snapshot = detached("lease", 1);
        let read = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &snapshot,
        )));
        let source = Arc::new(TestProjectionSource::new(Some(read.clone())));

        let first = source.acquire(Path::new("/canonical/ws"));
        assert_eq!(first.canonical_cwd(), Path::new("/canonical/ws"));
        assert!(Arc::ptr_eq(&first.read().unwrap(), &read));
        drop(first);
        assert_eq!(source.lock_state().release_lease_calls, 1);
        assert_eq!(source.lock_state().refs, 0);

        let second = source.acquire(Path::new("/canonical/ws"));
        second.release();
        assert_eq!(source.lock_state().release_lease_calls, 2);

        let third = source.acquire(Path::new("/canonical/ws"));
        drop(third);
        assert_eq!(source.lock_state().release_lease_calls, 3);
    }

    #[test]
    fn workspace_subscription_cold_warm_catchup_and_coalescing() {
        let s1 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("r1", 1),
        )));
        let s2 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("r2", 2),
        )));
        let s3 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("r3", 3),
        )));
        let source = Arc::new(TestProjectionSource::new(Some(Arc::clone(&s1))));

        let mut cold = WorkspaceProjectionSubscription::from_source(source.clone());
        assert_eq!(cold.current_revision(), 1);
        // First `changed` catches up immediately without waiting for a new publication.
        assert_eq!(ready_revision(cold.changed()), 1);
        assert_eq!(cold.snapshot_read().0, 1);

        // Recording `last_observed` via `snapshot_read` means `changed` now waits for a publication.
        let mut waiting = cold.changed();
        assert_eq!(poll_revision(&mut waiting), Poll::Pending);
        source.publish(Some(Arc::clone(&s2)));
        assert_eq!(poll_revision(&mut waiting), Poll::Ready(2));
        drop(waiting);
        let (revision, observed) = cold.snapshot_read();
        assert_eq!(revision, 2);
        assert!(Arc::ptr_eq(&observed.unwrap(), &s2));

        // Warm subscriber also catches up immediately, and rapid publications coalesce to latest.
        let mut warm = WorkspaceProjectionSubscription::from_source(source.clone());
        assert_eq!(ready_revision(warm.changed()), 2);
        assert_eq!(warm.snapshot_read().0, 2);
        source.publish(Some(Arc::clone(&s3)));
        source.publish(None);
        source.publish(Some(Arc::clone(&s2)));
        assert_eq!(ready_revision(warm.changed()), 5);
        let (revision, observed) = warm.snapshot_read();
        assert_eq!(revision, 5);
        assert!(Arc::ptr_eq(&observed.unwrap(), &s2));
    }

    #[test]
    fn workspace_subscription_records_cursor_via_snapshot_read() {
        let s1 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("one", 1),
        )));
        let source = Arc::new(TestProjectionSource::new(Some(s1)));
        let mut subscription = WorkspaceProjectionSubscription::from_source(source.clone());
        let (revision, read) = subscription.snapshot_read();
        assert_eq!(revision, 1);
        assert!(Arc::ptr_eq(&read.unwrap(), source.read().as_ref().unwrap()));
        let mut future = subscription.changed();
        assert_eq!(poll_revision(&mut future), Poll::Pending);
    }

    #[test]
    fn workspace_subscription_closes_check_then_wait_race() {
        let s1 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("before", 1),
        )));
        let s2 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("during", 2),
        )));
        let source = Arc::new(TestProjectionSource::new(Some(s1)));
        let mut subscription = WorkspaceProjectionSubscription::from_source(source.clone());
        assert_eq!(ready_revision(subscription.changed()), 1);

        // Publish synchronously inside `source.changed()` creation, after the initial check.
        let for_hook = Arc::clone(&s2);
        let weak_source = Arc::downgrade(&source);
        *source.changed_hook.lock().unwrap() = Some(Box::new(move || {
            if let Some(source) = weak_source.upgrade() {
                source.publish(Some(for_hook));
            }
        }));
        assert_eq!(ready_revision(subscription.changed()), 2);
        let (revision, observed) = subscription.snapshot_read();
        assert_eq!(revision, 2);
        assert!(Arc::ptr_eq(&observed.unwrap(), &s2));
    }

    #[test]
    fn workspace_subscription_release_is_terminal_and_level_triggered() {
        let s1 = Arc::new(SourcedConfigRead::from_input(sourced_input(
            ConfigScope::Global,
            &detached("active", 1),
        )));
        let source = Arc::new(TestProjectionSource::new(Some(s1)));
        let lease = source.acquire(Path::new("/ws"));
        let mut subscriber = WorkspaceProjectionSubscription::from_source(source.clone());
        let mut lease_subscriber = lease.subscribe();
        assert_eq!(ready_revision(subscriber.changed()), 1);
        assert_eq!(ready_revision(lease_subscriber.changed()), 1);

        drop(lease);
        assert!(source.read().is_none());
        assert_eq!(ready_revision(subscriber.changed()), 2);
        let (revision, read) = subscriber.snapshot_read();
        assert_eq!(revision, 2);
        assert!(read.is_none());

        // Repeated `changed()` after delivered release resolves immediately, never Pending.
        assert_eq!(ready_revision(subscriber.changed()), 2);
        assert_eq!(ready_revision(lease_subscriber.changed()), 2);
        assert_eq!(ready_revision(lease_subscriber.changed()), 2);

        // A late subscriber created after release also catches up and terminates cleanly.
        let mut late = WorkspaceProjectionSubscription::from_source(source);
        assert_eq!(ready_revision(late.changed()), 2);
        assert!(late.snapshot_read().1.is_none());
        assert_eq!(ready_revision(late.changed()), 2);
    }
}
