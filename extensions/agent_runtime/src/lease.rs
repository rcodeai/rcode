//! Turn-scoped `SessionLease` carriage (`AGT-API-07`, `PROTO-INV-04`).
//!
//! The turn owner acquires exactly one lease and stores it as typed `Turn Scope` state; every
//! nested agent/subagent scope inherits that same handle. The key is private to this extension:
//! no sibling or user extension may acquire, replace, or release the turn's lease.

use rcode_core::StateKey;
use rcode_protocol::SessionLease;
use std::sync::Arc;

/// The single lease held for the current turn, inherited by every nested agent/subagent scope.
pub(crate) const SESSION_LEASE: StateKey<Arc<dyn SessionLease>> =
    StateKey::new("agent_runtime.session_lease");
