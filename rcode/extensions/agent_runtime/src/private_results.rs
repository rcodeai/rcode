//! Runtime-issued scoped private tool result grants (`PROTO-API-16`).
//!
//! Agent Runtime owns issuance and revocation only; SessionStore owns the immutable objects. Every
//! grant borrows the already-admitted session lease (never acquires another), binds the trusted
//! session and issuance provenance, validates the effective grant identity, active session and
//! lineage on every use, and fences in-flight operations before its lease reference and participant
//! are released. Agent and execution identities record provenance only; any active same-session
//! caller grant may recall any same-session result.

use crate::util::lock_or_recover;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    keys, AgentContextState, AgentId, PrivateResultAccess, PrivateToolResult, SessionId,
    SessionLease,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

const MAX_PRIVATE_RESULT_ID_ATTEMPTS: usize = 64;

fn private_result_error(message: &str) -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: message.to_string(),
    }
}

fn unavailable_error() -> CoreError {
    private_result_error("private tool result is not available")
}

struct GrantBinding {
    session_id: SessionId,
    agent_id: AgentId,
}

impl GrantBinding {
    fn from_context(context: &AgentContextState) -> Self {
        Self {
            session_id: context.session_id.clone(),
            agent_id: context.agent_id.clone(),
        }
    }
}

fn is_same_grant(effective: &Arc<dyn PrivateResultAccess>, inner: &PrivateResultGrantInner) -> bool {
    let effective_addr = Arc::as_ptr(effective) as *const () as usize;
    let inner_addr = inner as *const PrivateResultGrantInner as *const () as usize;
    effective_addr == inner_addr
}

struct PrivateResultGrantInner {
    lease: Mutex<Option<Arc<dyn SessionLease>>>,
    binding: GrantBinding,
    execution_id: Option<String>,
    anchor_scope_id: ScopeId,
    revoked: AtomicBool,
    gate: RwLock<()>,
}

impl PrivateResultGrantInner {
    fn release_lease(&self) {
        let _ = lock_or_recover(&self.lease).take();
    }

    async fn enter(&self, scope: &Scope) -> CoreResult<tokio::sync::RwLockReadGuard<'_, ()>> {
        if self.revoked.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        let fence = self.gate.read().await;
        if self.revoked.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        self.authorize(scope)?;
        Ok(fence)
    }

    fn authorize(&self, scope: &Scope) -> CoreResult<()> {
        if !scope.lineage().contains(&self.anchor_scope_id) {
            return Err(unavailable_error());
        }
        let effective = scope
            .get_inherited::<Arc<dyn PrivateResultAccess>>(&keys::PRIVATE_RESULTS)?
            .ok_or_else(unavailable_error)?;
        if !is_same_grant(&effective, self) {
            return Err(unavailable_error());
        }
        let meta = scope
            .get_inherited(&keys::SESSION_META)?
            .ok_or_else(unavailable_error)?;
        if meta.session_id != self.binding.session_id {
            return Err(unavailable_error());
        }
        let context = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(unavailable_error)?;
        if context.session_id != self.binding.session_id {
            return Err(unavailable_error());
        }
        Ok(())
    }

    fn current_lease(&self) -> CoreResult<Arc<dyn SessionLease>> {
        if self.revoked.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        let lease = lock_or_recover(&self.lease)
            .as_ref()
            .map(Arc::clone)
            .ok_or(CoreError::Cancelled)?;
        if lease.session_id() != &self.binding.session_id {
            return Err(unavailable_error());
        }
        Ok(lease)
    }

}

#[async_trait]
impl PrivateResultAccess for PrivateResultGrantInner {
    async fn capture(
        &self,
        scope: &Scope,
        tool: &str,
        text: String,
        complete: bool,
    ) -> CoreResult<String> {
        let _fence = self.enter(scope).await?;
        let lease = self.current_lease()?;
        let mut result = PrivateToolResult {
            id: String::new(),
            agent_id: self.binding.agent_id.clone(),
            execution_id: self.execution_id.clone(),
            tool: tool.to_string(),
            text,
            complete,
        };
        for _ in 0..MAX_PRIVATE_RESULT_ID_ATTEMPTS {
            result.id = crate::subagent::random_word_handle();
            result.validate()?;
            if lease.put_private_result(&result).await? {
                return Ok(result.id);
            }
        }
        Err(private_result_error(
            "failed to allocate a unique private result ID",
        ))
    }

    async fn recall(&self, scope: &Scope, id: &str) -> CoreResult<PrivateToolResult> {
        let _fence = self.enter(scope).await?;
        let lease = self.current_lease()?;
        let result = lease
            .get_private_result(id)
            .await?
            .ok_or_else(unavailable_error)?;
        if result.id != id {
            return Err(unavailable_error());
        }
        Ok(result)
    }
}

/// Owned lifecycle handle for one issued private result grant.
///
/// Cloning is unnecessary: the public capability is shared through `access()` while this handle
/// remains with the runtime participant that revokes it before releasing its lease access.
pub(crate) struct PrivateResultGrant {
    inner: Arc<PrivateResultGrantInner>,
}

impl PrivateResultGrant {
    fn new(
        scope: &Scope,
        lease: Arc<dyn SessionLease>,
        context: &AgentContextState,
        execution_id: Option<String>,
    ) -> Self {
        Self {
            inner: Arc::new(PrivateResultGrantInner {
                lease: Mutex::new(Some(lease)),
                binding: GrantBinding::from_context(context),
                execution_id,
                anchor_scope_id: scope.id(),
                revoked: AtomicBool::new(false),
                gate: RwLock::new(()),
            }),
        }
    }

    pub(crate) fn access(&self) -> Arc<dyn PrivateResultAccess> {
        Arc::clone(&self.inner) as Arc<dyn PrivateResultAccess>
    }

    /// Marks the grant revoked and waits for every admitted operation to finish (`PROTO-API-16`).
    pub(crate) async fn revoke(&self) {
        self.inner.revoked.store(true, Ordering::Release);
        let _fence = self.inner.gate.write().await;
        self.inner.release_lease();
    }
}

impl Drop for PrivateResultGrant {
    fn drop(&mut self) {
        self.inner.revoked.store(true, Ordering::Release);
        self.inner.release_lease();
    }
}

/// Installs an ordinary agent-scoped grant on the exact turn/child scope and all its descendants.
pub(crate) fn install_agent_grant(
    scope: &Scope,
    lease: Arc<dyn SessionLease>,
    context: &AgentContextState,
) -> PrivateResultGrant {
    let grant = PrivateResultGrant::new(scope, lease, context, None);
    scope.set_local(&keys::PRIVATE_RESULTS, grant.access());
    grant
}

/// Installs a supervised execution-bound grant for the exact trusted `execution_id`.
pub(crate) fn install_supervised_grant(
    scope: &Scope,
    lease: Arc<dyn SessionLease>,
    context: &AgentContextState,
    execution_id: &str,
) -> CoreResult<PrivateResultGrant> {
    if execution_id.trim().is_empty() {
        return Err(CoreError::Config(
            "supervised private result grant requires a nonempty execution id".to_string(),
        ));
    }
    let grant = PrivateResultGrant::new(
        scope,
        lease,
        context,
        Some(execution_id.to_string()),
    );
    scope.set_local(&keys::PRIVATE_RESULTS, grant.access());
    Ok(grant)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        AgentContextState, ContextMode, DialogMessage, PrivateResultBuffer, SessionLease,
        SessionMeta,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct TestLease {
        session_id: SessionId,
        results: Mutex<PrivateResultBuffer>,
        collide_remaining: AtomicUsize,
        attempts: Mutex<Vec<String>>,
        get_calls: AtomicUsize,
        entered: Option<Arc<Notify>>,
        release: Option<Arc<Notify>>,
    }

    impl TestLease {
        fn new(session_id: &str) -> Arc<Self> {
            Arc::new(Self {
                session_id: SessionId::new(session_id),
                results: Mutex::new(PrivateResultBuffer::default()),
                collide_remaining: AtomicUsize::new(0),
                attempts: Mutex::new(Vec::new()),
                get_calls: AtomicUsize::new(0),
                entered: None,
                release: None,
            })
        }
    }

    #[async_trait]
    impl SessionLease for TestLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(&self, _source: &AgentId, _target: &AgentId) -> CoreResult<()> {
            Ok(())
        }

        async fn put_private_result(&self, result: &PrivateToolResult) -> CoreResult<bool> {
            self.attempts.lock().unwrap().push(result.id.clone());
            if let Some(entered) = &self.entered {
                entered.notify_one();
            }
            if let Some(release) = &self.release {
                release.notified().await;
            }
            let remaining = self.collide_remaining.load(Ordering::SeqCst);
            if remaining > 0 {
                self.collide_remaining.store(remaining - 1, Ordering::SeqCst);
                return Ok(false);
            }
            self.results.lock().unwrap().put(result)
        }

        async fn get_private_result(&self, id: &str) -> CoreResult<Option<PrivateToolResult>> {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            self.results.lock().unwrap().get(id)
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    fn context(session: &str, agent: &str) -> AgentContextState {
        AgentContextState {
            session_id: SessionId::new(session),
            agent_id: AgentId::new(agent),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            role: None,
            allowed_tools: None,
        }
    }

    fn session_meta(session_id: &SessionId) -> SessionMeta {
        SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    fn session_scope(context: &AgentContextState) -> (Scope, Scope) {
        let root = Scope::new_root(ConfigDocument::new());
        let session = root.fork();
        session.set_local(&keys::SESSION_META, session_meta(&context.session_id));
        let agent = session.fork();
        agent.set_local(&keys::AGENT_CONTEXT, context.clone());
        (root, agent)
    }

    fn is_word_id(id: &str) -> bool {
        let words: Vec<&str> = id.split('-').collect();
        words.len() == 3
            && words
                .iter()
                .all(|word| !word.is_empty() && word.bytes().all(|b| b.is_ascii_lowercase()))
    }

    #[tokio::test]
    async fn session_grants_share_results_across_agents_siblings_and_modes() {
        let lease = TestLease::new("session-one");
        let parent_context = context("session-one", "agent-one");
        let mut child_context = context("session-one", "agent-child");
        child_context.parent_agent_id = Some(parent_context.agent_id.clone());
        child_context.depth = 1;
        child_context.context_mode = ContextMode::Isolated;
        child_context.role = Some("child-role".to_string());
        let (_root, parent_scope) = session_scope(&parent_context);
        let parent_grant = install_agent_grant(&parent_scope, lease.clone(), &parent_context);
        let parent_access = parent_grant.access();

        let parent_id = parent_access
            .capture(&parent_scope, "shell", "parent output".to_string(), true)
            .await
            .expect("capture parent");
        assert!(is_word_id(&parent_id), "private result ID must be three words: {parent_id}");
        let parent_result = parent_access
            .recall(&parent_scope, &parent_id)
            .await
            .expect("recall own parent result");
        assert_eq!(parent_result.agent_id, parent_context.agent_id);
        assert_eq!(parent_result.execution_id, None);
        assert_eq!(parent_result.tool, "shell");
        assert_eq!(parent_result.text, "parent output");
        assert!(parent_result.complete);

        let child_scope = parent_scope.fork();
        child_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        let child_grant = install_agent_grant(&child_scope, lease.clone(), &child_context);
        let child_access = child_grant.access();
        let child_id = child_access
            .capture(&child_scope, "shell", "child output".to_string(), true)
            .await
            .expect("capture child");
        assert!(is_word_id(&child_id));
        assert_ne!(child_id, parent_id);

        let child_reads_parent = child_access
            .recall(&child_scope, &parent_id)
            .await
            .expect("child grant recalls parent result in same session");
        assert_eq!(child_reads_parent, parent_result);
        let parent_reads_child = parent_access
            .recall(&parent_scope, &child_id)
            .await
            .expect("parent grant recalls child result in same session");
        assert_eq!(parent_reads_child.agent_id, child_context.agent_id);
        assert_eq!(parent_reads_child.execution_id, None);
        assert_eq!(parent_reads_child.text, "child output");

        let supervised_scope = parent_scope.fork();
        let supervised_grant =
            install_supervised_grant(&supervised_scope, lease.clone(), &parent_context, "exec-auto")
                .expect("supervised grant");
        let supervised_access = supervised_grant.access();
        let supervised_id = supervised_access
            .capture(&supervised_scope, "shell", "auto task output".to_string(), true)
            .await
            .expect("capture supervised");
        let supervised_result = supervised_access
            .recall(&supervised_scope, &supervised_id)
            .await
            .expect("supervised recall own");
        assert_eq!(supervised_result.execution_id.as_deref(), Some("exec-auto"));
        assert_eq!(supervised_result.agent_id, parent_context.agent_id);

        let sibling_scope = parent_scope.fork();
        let sibling_grant = install_supervised_grant(
            &sibling_scope,
            lease.clone(),
            &parent_context,
            "exec-sibling",
        )
        .expect("sibling supervised grant");
        let sibling_id = sibling_grant
            .access()
            .capture(&sibling_scope, "shell", "sibling output".to_string(), true)
            .await
            .expect("capture sibling");
        let sibling_result = supervised_access
            .recall(&supervised_scope, &sibling_id)
            .await
            .expect("supervised grant recalls sibling execution result");
        assert_eq!(sibling_result.execution_id.as_deref(), Some("exec-sibling"));
        assert_eq!(sibling_result.text, "sibling output");

        let foreground_from_supervised = supervised_access
            .recall(&supervised_scope, &parent_id)
            .await
            .expect("supervised grant recalls foreground result");
        assert_eq!(foreground_from_supervised.execution_id, None);
        assert_eq!(foreground_from_supervised.agent_id, parent_context.agent_id);
        let child_from_supervised = supervised_access
            .recall(&supervised_scope, &child_id)
            .await
            .expect("supervised grant recalls child result");
        assert_eq!(child_from_supervised.agent_id, child_context.agent_id);
        let supervised_from_child = child_access
            .recall(&child_scope, &supervised_id)
            .await
            .expect("child grant recalls supervised result");
        assert_eq!(supervised_from_child.execution_id.as_deref(), Some("exec-auto"));

        parent_grant.revoke().await;
        child_grant.revoke().await;
        supervised_grant.revoke().await;
        sibling_grant.revoke().await;
    }

    #[tokio::test]
    async fn shadowed_ancestor_missing_identity_and_foreign_session_are_rejected() {
        let lease = TestLease::new("session-one");
        let base_context = context("session-one", "agent-one");
        let (_root, scope) = session_scope(&base_context);
        let grant = install_agent_grant(&scope, lease.clone(), &base_context);
        let access = grant.access();
        assert!(
            install_supervised_grant(&scope, lease.clone(), &base_context, " ").is_err(),
            "empty execution id is rejected"
        );
        let id = access
            .capture(&scope, "shell", "owned output".to_string(), true)
            .await
            .expect("capture");

        // An inherited unshadowed grant is effective on a same-session descendant.
        let inherited = scope.fork();
        assert!(access.recall(&inherited, &id).await.is_ok());

        // A descendant's local grant shadows the ancestor grant, even for the same session.
        let child_context = context("session-one", "agent-child");
        let shadowed_scope = scope.fork();
        shadowed_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        let child_grant = install_agent_grant(&shadowed_scope, lease.clone(), &child_context);
        let child_access = child_grant.access();
        assert!(child_access.recall(&shadowed_scope, &id).await.is_ok());
        assert!(
            access.recall(&shadowed_scope, &id).await.is_err(),
            "shadowed ancestor grant is rejected"
        );
        let deeper = shadowed_scope.fork();
        assert!(child_access.recall(&deeper, &id).await.is_ok());
        assert!(
            access.recall(&deeper, &id).await.is_err(),
            "shadowed ancestor grant stays rejected on descendants"
        );

        // Same-session agent identity is provenance, not a read restriction.
        let replaced = scope.fork();
        let mut other_context = base_context.clone();
        other_context.agent_id = AgentId::new("agent-two");
        replaced.set_local(&keys::AGENT_CONTEXT, other_context);
        assert!(access.recall(&replaced, &id).await.is_ok());

        // A descendant switched to a foreign session identity is rejected.
        let foreign = scope.fork();
        let mut foreign_context = base_context.clone();
        foreign_context.session_id = SessionId::new("session-two");
        foreign_context.agent_id = AgentId::new("agent-two");
        foreign.set_local(
            &keys::SESSION_META,
            session_meta(&foreign_context.session_id),
        );
        foreign.set_local(&keys::AGENT_CONTEXT, foreign_context.clone());
        assert!(access.recall(&foreign, &id).await.is_err());
        assert!(access
            .capture(&foreign, "shell", "foreign".to_string(), true)
            .await
            .is_err());

        // A grant issued under another session cannot read this session or vice versa.
        let foreign_lease = TestLease::new("session-two");
        let (_foreign_root, foreign_scope) = session_scope(&foreign_context);
        let foreign_grant =
            install_agent_grant(&foreign_scope, foreign_lease.clone(), &foreign_context);
        let foreign_access = foreign_grant.access();
        let foreign_id = foreign_access
            .capture(&foreign_scope, "shell", "foreign output".to_string(), true)
            .await
            .expect("capture foreign");
        assert!(access.recall(&foreign_scope, &foreign_id).await.is_err());
        assert!(foreign_access.recall(&scope, &id).await.is_err());
        assert!(foreign_access
            .recall(&foreign, &foreign_id)
            .await
            .is_err());
        assert!(foreign_access
            .recall(&foreign_scope, &foreign_id)
            .await
            .is_ok());

        // Missing required identity after issuance is rejected.
        let removable_root = Scope::new_root(ConfigDocument::new());
        let removable = removable_root.fork();
        removable.set_local(
            &keys::SESSION_META,
            session_meta(&base_context.session_id),
        );
        removable.set_local(&keys::AGENT_CONTEXT, base_context.clone());
        let removable_grant = install_agent_grant(&removable, lease.clone(), &base_context);
        let removable_access = removable_grant.access();
        let removable_id = removable_access
            .capture(&removable, "shell", "removable".to_string(), true)
            .await
            .expect("capture removable");
        let _ = removable
            .remove_local(&keys::AGENT_CONTEXT)
            .expect("remove local context");
        assert!(removable_access
            .recall(&removable, &removable_id)
            .await
            .is_err());

        let no_meta_root = Scope::new_root(ConfigDocument::new());
        let no_meta = no_meta_root.fork();
        no_meta.set_local(&keys::SESSION_META, session_meta(&base_context.session_id));
        no_meta.set_local(&keys::AGENT_CONTEXT, base_context.clone());
        let no_meta_grant = install_agent_grant(&no_meta, lease.clone(), &base_context);
        let no_meta_access = no_meta_grant.access();
        let _ = no_meta
            .remove_local(&keys::SESSION_META)
            .expect("remove local meta");
        assert!(no_meta_access
            .capture(&no_meta, "shell", "x".to_string(), true)
            .await
            .is_err());

        // A grant bound to this session rejects a lease from another session.
        let mismatched_scope = scope.fork();
        let mismatched_lease_grant =
            install_agent_grant(&mismatched_scope, TestLease::new("session-two"), &base_context);
        assert!(mismatched_lease_grant
            .access()
            .capture(&mismatched_scope, "shell", "x".to_string(), true)
            .await
            .is_err());

        grant.revoke().await;
        child_grant.revoke().await;
        foreign_grant.revoke().await;
        removable_grant.revoke().await;
        no_meta_grant.revoke().await;
        mismatched_lease_grant.revoke().await;
    }

    #[tokio::test]
    async fn grant_retries_colliding_word_ids_and_keeps_store_unique() {
        let lease = TestLease::new("session-one");
        lease.collide_remaining.store(2, Ordering::SeqCst);
        let context = context("session-one", "agent-one");
        let (_root, scope) = session_scope(&context);
        let grant = install_agent_grant(&scope, lease.clone(), &context);
        let access = grant.access();

        let id = access
            .capture(&scope, "shell", "payload".to_string(), true)
            .await
            .expect("capture after collisions");
        let attempts = lease.attempts.lock().unwrap().clone();
        assert_eq!(attempts.len(), 3);
        assert!(attempts.iter().all(|candidate| is_word_id(candidate)));
        assert_eq!(
            attempts.iter().collect::<std::collections::HashSet<_>>().len(),
            attempts.len(),
            "collision retries use fresh words"
        );
        assert_eq!(attempts[2], id);
        let recalled = access.recall(&scope, &id).await.expect("recall stored");
        assert_eq!(recalled.text, "payload");
        grant.revoke().await;
    }

    #[tokio::test]
    async fn revocation_fences_in_flight_capture_and_blocks_further_store_access() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let lease = Arc::new(TestLease {
            session_id: SessionId::new("session-one"),
            results: Mutex::new(PrivateResultBuffer::default()),
            collide_remaining: AtomicUsize::new(0),
            attempts: Mutex::new(Vec::new()),
            get_calls: AtomicUsize::new(0),
            entered: Some(Arc::clone(&entered)),
            release: Some(Arc::clone(&release)),
        });
        let context = context("session-one", "agent-one");
        let (_root, scope) = session_scope(&context);
        let grant = install_agent_grant(&scope, lease.clone(), &context);
        let capture_access = grant.access();
        let check_access = grant.access();
        let capture_scope = scope.clone();

        let capture = tokio::spawn(async move {
            capture_access
                .capture(&capture_scope, "shell", "payload".to_string(), true)
                .await
        });
        entered.notified().await;

        let revoke_task = tokio::spawn(async move { grant.revoke().await });
        let mut revoked = false;
        for _ in 0..1_000 {
            match check_access.recall(&scope, "amber-fox-glow").await {
                Err(CoreError::Cancelled) => {
                    revoked = true;
                    break;
                }
                _ => tokio::task::yield_now().await,
            }
        }
        assert!(revoked, "revocation takes effect before fence completion");
        assert!(
            !revoke_task.is_finished(),
            "revocation must wait for admitted in-flight operations"
        );

        release.notify_one();
        let id = capture
            .await
            .expect("capture task joins")
            .expect("admitted capture completes");
        assert!(is_word_id(&id));
        revoke_task.await.expect("revoke task joins");

        let get_calls = lease.get_calls.load(Ordering::SeqCst);
        assert!(matches!(
            check_access.recall(&scope, &id).await,
            Err(CoreError::Cancelled)
        ));
        assert!(matches!(
            check_access
                .capture(&scope, "shell", "after".to_string(), true)
                .await,
            Err(CoreError::Cancelled)
        ));
        assert_eq!(
            lease.get_calls.load(Ordering::SeqCst),
            get_calls,
            "revoked operations must not reach the store"
        );
    }
}
