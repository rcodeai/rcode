//! Eligible deliverable tool-text staging and post-settlement private result publication.
//!
//! Spec: PROTO-API-16, TOOL-API-03, TOOL-API-04, TOOL-API-06

use crate::output;
use rcode_core::Scope;
use rcode_protocol::{
    keys, PrivateResultAccess, ToolCallResult, PRIVATE_RESULT_MAX_BYTES,
};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

tokio::task_local! {
    static CAPTURE: Arc<CaptureState>;
}

#[derive(Debug)]
struct Preimage {
    text: String,
    complete: bool,
}

struct CaptureState {
    eligible: bool,
    enabled: AtomicBool,
    tool: String,
    preimage: Mutex<Option<Preimage>>,
    cap_truncated: AtomicBool,
    discarded: AtomicBool,
}

/// Invocation-private capture staging and publication state.
///
/// Clones share the same invocation staging state so a managed delivery callback can publish
/// only after the winning result has passed cancellation arbitration.
#[derive(Clone)]
pub(crate) struct CaptureGuard {
    state: Arc<CaptureState>,
}

/// Outcome of the single post-settlement publication attempt for a staged preimage.
pub(crate) enum CapturePublication {
    NotStaged,
    Captured { id: String, complete: bool },
    Unavailable,
}

/// Whether text from this tool may be captured as a private deliverable result.
pub(crate) fn tool_eligible(tool: &str, is_file_tool: bool) -> bool {
    if is_file_tool {
        return false;
    }
    !matches!(
        tool,
        "read"
            | "write"
            | "edit"
            | "bgtask_list"
            | "bgtask_get"
            | "bgtask_stop"
            | "bgtask_wait"
    )
}

impl CaptureGuard {
    pub(crate) fn new(
        scope: &Scope,
        tool: &str,
        eligible: bool,
        capture_enabled: bool,
    ) -> Self {
        // A disabled capture facility bypasses preimage staging, storage and locator generation
        // while ordinary output truncation still applies. `eligible` gates later re-enablement
        // through `observe_scope` when the facility is disabled for this invocation.
        let eligible = eligible && capture_enabled;
        let enabled = eligible
            && scope
                .get_inherited(&keys::PRIVATE_RESULTS)
                .ok()
                .flatten()
                .is_some();
        Self {
            state: Arc::new(CaptureState {
                eligible,
                enabled: AtomicBool::new(enabled),
                tool: tool.to_string(),
                preimage: Mutex::new(None),
                cap_truncated: AtomicBool::new(false),
                discarded: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.state.enabled.load(Ordering::SeqCst)
    }

    /// Allows a managed work scope to supply an effective grant shadowing the caller scope.
    pub(crate) fn observe_scope(&self, scope: &Scope) {
        if self.state.eligible
            && !self.enabled()
            && scope
                .get_inherited(&keys::PRIVATE_RESULTS)
                .ok()
                .flatten()
                .is_some()
        {
            self.state.enabled.store(true, Ordering::SeqCst);
        }
    }

    /// Whether a staged preimage remains to be published (not discarded or consumed).
    pub(crate) fn has_pending_capture(&self) -> bool {
        !self.is_discarded() && self.has_preimage()
    }

    pub(crate) fn has_preimage(&self) -> bool {
        self.state
            .preimage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    fn is_discarded(&self) -> bool {
        self.state.discarded.load(Ordering::SeqCst)
    }

    /// Runs the actual tool future with this invocation's staging context installed.
    ///
    /// The invocation-local context is installed even when this invocation disables capture, so
    /// a nested tool invocation can never observe and stage into an outer invocation's guard.
    pub(crate) async fn track<F: Future>(&self, future: F) -> F::Output {
        CAPTURE.scope(Arc::clone(&self.state), future).await
    }

    fn store(&self, preimage: Preimage) {
        let mut slot = self
            .state
            .preimage
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(preimage);
        }
    }

    /// Stages a preimage owned by the caller that exceeds the scalar output limit.
    ///
    /// Spec: PROTO-API-16, TOOL-API-03
    pub(crate) fn stage_and_bound(&self, mut output: String, max_chars: usize) -> (String, bool) {
        if !self.enabled() || self.is_discarded() {
            return (output, false);
        }
        let original_len = output.len();
        let bound_boundary = crate::char_prefix(&output, max_chars).len();
        if bound_boundary < original_len {
            self.state.cap_truncated.store(true, Ordering::SeqCst);
        }
        if self.has_preimage() || bound_boundary == original_len {
            return (output, false);
        }
        let capture_cut = original_len > PRIVATE_RESULT_MAX_BYTES;
        let cap_boundary = output::floor_char_boundary(
            &output,
            if capture_cut {
                PRIVATE_RESULT_MAX_BYTES
            } else {
                original_len
            },
        );
        let bounded = output[..bound_boundary].to_string();
        if capture_cut {
            output.truncate(cap_boundary);
        }
        self.store(Preimage {
            text: output,
            complete: !capture_cut,
        });
        (bounded, true)
    }

    /// Stages a copy of the winning output when the actual report body budget is smaller.
    pub(crate) fn stage_copy(&self, output: &str) -> bool {
        if !self.enabled() || self.is_discarded() || self.has_preimage() || output.is_empty() {
            return false;
        }
        let complete = output.len() <= PRIVATE_RESULT_MAX_BYTES;
        let boundary = output::floor_char_boundary(output, PRIVATE_RESULT_MAX_BYTES);
        self.store(Preimage {
            text: output[..boundary].to_string(),
            complete,
        });
        true
    }

    /// Drops any held preimage and permanently disqualifies this invocation from publication.
    pub(crate) fn discard(&self) {
        self.state.discarded.store(true, Ordering::SeqCst);
        self.state
            .preimage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    async fn publish_with_grant(
        &self,
        scope: &Scope,
        grant: Option<Arc<dyn PrivateResultAccess>>,
    ) -> CapturePublication {
        if self.is_discarded() {
            return CapturePublication::NotStaged;
        }
        let preimage = self
            .state
            .preimage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(Preimage { text, complete }) = preimage else {
            return CapturePublication::NotStaged;
        };
        let Some(grant) = grant else {
            return CapturePublication::Unavailable;
        };
        match grant
            .capture(scope, &self.state.tool, text, complete)
            .await
        {
            Ok(id) => CapturePublication::Captured { id, complete },
            Err(_) => CapturePublication::Unavailable,
        }
    }

    async fn publish_and_prefix(
        &self,
        scope: &Scope,
        grant: Option<Arc<dyn PrivateResultAccess>>,
        result: &mut ToolCallResult,
        max_output_chars: usize,
        report_bytes: Option<usize>,
    ) {
        match self.publish_with_grant(scope, grant).await {
            CapturePublication::NotStaged => {}
            CapturePublication::Captured { id, complete } => {
                let prefix = reference_prefix(&id, &self.state.tool, complete);
                if output::prefix_within_budget(&mut result.output, &prefix, max_output_chars) {
                    result.truncated = true;
                }
            }
            CapturePublication::Unavailable => {
                let prefix = unavailable_prefix(&self.state.tool);
                if output::prefix_within_budget(&mut result.output, &prefix, max_output_chars) {
                    result.truncated = true;
                }
            }
        }
        if let Some(report_bytes) = report_bytes {
            let boundary = output::floor_char_boundary(&result.output, report_bytes);
            if boundary < result.output.len() {
                result.output.truncate(boundary);
                result.truncated = true;
            }
        }
    }

    /// Publishes a settled foreground result and prefixes the bounded excerpt when staged.
    ///
    /// Spec: PROTO-API-16, TOOL-API-03
    pub(crate) async fn finalize_result(
        &self,
        scope: &Scope,
        result: &mut ToolCallResult,
        max_output_chars: usize,
    ) {
        if result.is_error {
            self.discard();
            return;
        }
        if !self.enabled() || self.is_discarded() {
            return;
        }
        let grant: Option<Arc<dyn PrivateResultAccess>> = scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .ok()
            .flatten();
        self.publish_and_prefix(scope, grant, result, max_output_chars, None)
            .await;
    }

    /// Publishes a staged inline capture using the caller scope and ordinary effective grant
    /// retained by the enrolled delivery action.
    pub(crate) async fn finalize_result_with_grant(
        &self,
        scope: &Scope,
        grant: Option<Arc<dyn PrivateResultAccess>>,
        result: &mut ToolCallResult,
        max_output_chars: usize,
    ) {
        if result.is_error {
            self.discard();
            return;
        }
        if !self.enabled() || self.is_discarded() {
            return;
        }
        self.publish_and_prefix(scope, grant, result, max_output_chars, None)
            .await;
    }

    /// Publishes a winning managed result only when the original cap lost bytes or the actual
    /// transferred report body budget is below the output length.
    ///
    /// Under the tool cap with no loss the winning result is returned directly without an
    /// extra copy or publication.
    ///
    /// Spec: PROTO-API-16, TOOL-API-03
    pub(crate) async fn finalize_managed(
        &self,
        scope: &Scope,
        result: &mut ToolCallResult,
        tool_max_output_chars: usize,
        report_budget: Option<usize>,
    ) {
        if result.is_error {
            self.discard();
            return;
        }
        if !self.enabled() || self.is_discarded() {
            return;
        }
        let cap_lost = self.state.cap_truncated.load(Ordering::SeqCst) || self.has_preimage();
        let report_exceeds = report_budget.is_some_and(|budget| result.output.len() > budget);
        if !cap_lost && !report_exceeds {
            self.discard();
            return;
        }
        if !self.has_preimage() && !self.stage_copy(&result.output) {
            self.discard();
            return;
        }
        let grant: Option<Arc<dyn PrivateResultAccess>> = scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .ok()
            .flatten();
        self.publish_and_prefix(scope, grant, result, tool_max_output_chars, report_budget).await;
    }
}

/// Whether shell may stage its full pre-truncation text in this invocation.
pub(crate) fn enabled() -> bool {
    CAPTURE
        .try_with(|state| state.enabled.load(Ordering::SeqCst))
        .unwrap_or(false)
}

/// Stages shell's full merged stream text before its own output truncation loses bytes.
pub(crate) fn stage_shell(mut text: String, complete: bool) {
    let _ = CAPTURE.try_with(|state| {
        if !state.enabled.load(Ordering::SeqCst) || state.discarded.load(Ordering::SeqCst) {
            return;
        }
        let complete = if text.len() > PRIVATE_RESULT_MAX_BYTES {
            let boundary = output::floor_char_boundary(&text, PRIVATE_RESULT_MAX_BYTES);
            text.truncate(boundary);
            false
        } else {
            complete
        };
        let mut slot = state
            .preimage
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(Preimage { text, complete });
        }
    });
}

fn bounded_tool_label(tool: &str) -> String {
    tool.chars()
        .map(|character| if character.is_control() { ' ' } else { character })
        .take(64)
        .collect()
}

pub(crate) fn reference_prefix(id: &str, tool: &str, complete: bool) -> String {
    let tool = bounded_tool_label(tool);
    if complete {
        format!("artifact://{id} (tool: {tool}; completeness: complete)")
    } else {
        format!(
            "artifact://{id} (tool: {tool}; completeness: incomplete; remaining output is not recoverable)"
        )
    }
}

pub(crate) fn unavailable_prefix(tool: &str) -> String {
    let tool = bounded_tool_label(tool);
    format!("artifact capture unavailable (tool: {tool}); full output was not retained")
}

#[cfg(test)]
mod tests {
    use super::{enabled, stage_shell, CaptureGuard, CaptureState};
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex};

    fn guard(tool: &str, enabled: bool) -> CaptureGuard {
        CaptureGuard {
            state: Arc::new(CaptureState {
                eligible: enabled,
                enabled: AtomicBool::new(enabled),
                tool: tool.to_string(),
                preimage: Mutex::new(None),
                cap_truncated: AtomicBool::new(false),
                discarded: AtomicBool::new(false),
            }),
        }
    }

    #[test]
    fn capture_uses_scalar_limit_and_byte_storage_guard() {
        let capture = guard("tool", true);
        let (output, truncated) = capture.stage_and_bound("😀éx".to_string(), 2);
        assert_eq!(output, "😀é");
        assert!(truncated);
        let slot = capture.state.preimage.lock().unwrap();
        let preimage = slot.as_ref().unwrap();
        assert_eq!(preimage.text, "😀éx");
        assert!(preimage.complete);

        let exact = guard("tool", true);
        let (output, truncated) = exact.stage_and_bound("😀é".to_string(), 2);
        assert_eq!(output, "😀é");
        assert!(!truncated);
        assert!(!exact.has_preimage());
    }

    #[tokio::test]
    async fn disabled_nested_guard_masks_outer_capture_staging() {
        let outer = guard("outer", true);
        let inner = guard("inner", false);
        outer
            .track(async {
                assert!(enabled());
                inner
                    .track(async {
                        assert!(!enabled());
                        stage_shell("inner-secret".repeat(100), true);
                    })
                    .await;
                assert!(enabled(), "outer guard is restored after the nested call");
                assert!(
                    !outer.has_preimage(),
                    "inner output must never stage into the outer capture"
                );
                stage_shell("outer-output".repeat(100), true);
            })
            .await;
        assert!(outer.has_preimage());
        assert!(!inner.has_preimage());
    }
}
