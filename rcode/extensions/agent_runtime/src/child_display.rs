use crate::util::lock_or_recover;
use rcode_core::{Scope, StateKey};
use rcode_protocol::{
    keys, AgentId, ChildDisplayEvent, ChildDisplaySink, DialogMessage, Role, SessionId,
    SubagentActivity, SubagentMessage, ThinkingDisplay, ToolFeedback, ToolPresentation,
    ToolPresentationHandle, ToolPresentationMode, ToolPresentationStatus, ToolPreview,
    ToolPreviewKind, ToolReference, ToolRegistry, ToolResultDisplay, ToolResultSegment, TurnDisplayAnchor,
    TurnDisplayAnchorKind, TurnId, BGTASK_REPORT_EXECUTION_PREFIX, THINKING_DISPLAY_KEY,
    TOOL_PRESENTATION_KEY,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const MAX_CAPTURE_BYTES: usize = 128 * 1024;
const MAX_CAPTURE_ITEMS: usize = 256;
const MAX_BASELINE_BYTES: usize = MAX_CAPTURE_BYTES / 2;
const MAX_BASELINE_ITEMS: usize = MAX_CAPTURE_ITEMS / 2;
const MAX_ITEM_BYTES: usize = 32 * 1024;
const MAX_ACTIVITY_PRESENTATION_BYTES: usize = MAX_ITEM_BYTES / 2;
const MAX_TASK_SUMMARY_CHARS: usize = 1024;
const MAX_PREVIEW_TEXT_TAIL_CHARS: usize = 512;
const MAX_PREVIEW_TOOL_NAME_CHARS: usize = 48;

#[derive(Debug, Default)]
pub(crate) struct ChildDisplays {
    executions: Arc<Mutex<HashMap<rcode_protocol::AgentId, Arc<ChildDisplayExecution>>>>,
    next_generation: AtomicU64,
}

impl ChildDisplays {
    pub(crate) fn project_history(
        session_id: &SessionId,
        agent_id: &AgentId,
        messages: &[DialogMessage],
        registry: Option<&ToolRegistry>,
    ) -> (Vec<SubagentMessage>, bool) {
        let result_displays = registry
            .map(|registry| {
                ToolPresentation::history_results_for_agent(
                    session_id, agent_id, messages, registry,
                )
            })
            .unwrap_or_default();
        project_history_with_limits(
            session_id,
            agent_id,
            messages,
            None,
            MAX_BASELINE_BYTES,
            MAX_BASELINE_ITEMS,
            &result_displays,
        )
    }

    /// Inserts one terminal report into the current live capture of the exact child agent.
    ///
    /// Report publication keeps event ownership on the original execution scope, while the live
    /// child view may belong to a resumed generation. Insertion targets only the current map
    /// entry for `child` and deduplicates by the report's independent execution identity.
    pub(crate) fn apply_report_presentation(
        &self,
        child: &AgentId,
        presentation: &ToolPresentation,
    ) -> bool {
        if presentation.agent_id != *child {
            return false;
        }
        let execution = {
            let executions = lock_or_recover(&self.executions);
            executions.get(child).cloned()
        };
        let Some(execution) = execution else {
            return false;
        };
        let mut state = lock_or_recover(&execution.state);
        let inserted = state.insert_report_presentation(presentation);
        drop(state);
        inserted
    }

    pub(crate) fn begin(
        &self,
        session_id: &SessionId,
        child: rcode_protocol::AgentId,
        task_summary: Option<String>,
        turn_id: TurnId,
        input_anchor: Option<TurnDisplayAnchor>,
        baseline: &[DialogMessage],
        baseline_seeded: bool,
        registry: Option<&ToolRegistry>,
    ) -> ChildDisplayGuard {
        let generation = ChildDisplayGeneration(
            self.next_generation
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1),
        );
        let execution = Arc::new(ChildDisplayExecution {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            state: Mutex::new(CaptureState::new(
                session_id,
                &child,
                generation,
                task_summary,
                turn_id,
                input_anchor,
                baseline,
                baseline_seeded,
                registry,
            )),
            preview: Mutex::new(PreviewDispatch::default()),
        });
        let replaced = lock_or_recover(&self.executions)
            .insert(child.clone(), Arc::clone(&execution));
        // A new execution generation retires the replaced binding's preview without touching
        // any other invocation's handle.
        if let Some(replaced) = replaced {
            replaced.retire_preview();
        }
        ChildDisplayGuard {
            executions: Arc::clone(&self.executions),
            child,
            execution,
        }
    }

    pub(crate) fn snapshot(
        &self,
        child: &rcode_protocol::AgentId,
    ) -> ChildDisplaySnapshot {
        let executions = lock_or_recover(&self.executions);
        let Some(execution) = executions.get(child) else {
            return ChildDisplaySnapshot::idle(ChildDisplayGeneration(0));
        };
        let state = lock_or_recover(&execution.state);
        ChildDisplaySnapshot {
            generation: state.generation,
            running: state.running,
            task_summary: state.task_summary.clone(),
            messages: state.baseline.clone(),
            live: state.live.clone(),
            truncated: state.truncated,
        }
    }

    pub(crate) fn is_current_generation(
        &self,
        child: &rcode_protocol::AgentId,
        generation: &ChildDisplayGeneration,
    ) -> bool {
        let executions = lock_or_recover(&self.executions);
        match executions.get(child) {
            Some(execution) => lock_or_recover(&execution.state).generation == *generation,
            None => *generation == ChildDisplayGeneration(0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChildDisplayGeneration(u64);

#[derive(Debug, Clone)]
pub(crate) struct ChildDisplaySnapshot {
    pub(crate) generation: ChildDisplayGeneration,
    pub(crate) running: bool,
    pub(crate) task_summary: Option<String>,
    pub(crate) messages: Vec<SubagentMessage>,
    pub(crate) live: Vec<SubagentActivity>,
    pub(crate) truncated: bool,
}

impl ChildDisplaySnapshot {
    fn idle(generation: ChildDisplayGeneration) -> Self {
        Self {
            generation,
            running: false,
            task_summary: None,
            messages: Vec::new(),
            live: Vec::new(),
            truncated: false,
        }
    }
}

pub(crate) struct ChildDisplayGuard {
    executions: Arc<Mutex<HashMap<rcode_protocol::AgentId, Arc<ChildDisplayExecution>>>>,
    child: rcode_protocol::AgentId,
    execution: Arc<ChildDisplayExecution>,
}

impl ChildDisplayGuard {
    /// Binds the exact validated launch handle to this current child display generation.
    pub(crate) fn bind_preview(&self, handle: ToolPresentationHandle) {
        self.execution.bind_preview(handle);
    }

    /// Retires the bound preview handle on settlement, cancellation or ownership loss while
    /// preserving the display projection until the guard is dropped. Never clears a foreign call.
    pub(crate) fn retire_preview(&self) {
        self.execution.retire_preview();
    }

    pub(crate) fn set_input_anchor(&self, anchor: Option<TurnDisplayAnchor>) {
        lock_or_recover(&self.execution.state).set_input_anchor(anchor);
    }

    pub(crate) fn attach(&self, scope: &Scope) {
        let sink: Arc<dyn ChildDisplaySink> = self.execution.clone();
        scope.set_local(&keys::CHILD_DISPLAY_SINK, sink);
        scope.set_local(&CHILD_DISPLAY_CAPTURE, self.execution.clone());
    }
}

impl Drop for ChildDisplayGuard {
    fn drop(&mut self) {
        {
            let executions = lock_or_recover(&self.executions);
            if executions
                .get(&self.child)
                .is_some_and(|current| Arc::ptr_eq(current, &self.execution))
            {
                lock_or_recover(&self.execution.state).clear_for_idle();
            }
        }
        // Only this execution's bound handle is cleared; a replaced generation's binding is
        // already retired and foreign invocations are never touched.
        self.execution.retire_preview();
    }
}

#[derive(Debug, Default)]
struct PreviewDispatch {
    handle: Option<ToolPresentationHandle>,
    sent: Option<ToolPreview>,
}

#[derive(Debug)]
struct ChildDisplayExecution {
    session_id: SessionId,
    agent_id: AgentId,
    state: Mutex<CaptureState>,
    preview: Mutex<PreviewDispatch>,
}

impl ChildDisplayExecution {
    fn seed_history(&self, messages: &[DialogMessage], registry: Option<&ToolRegistry>) {
        {
            let state = lock_or_recover(&self.state);
            if !state.running || state.baseline_seeded {
                return;
            }
        }
        // Provider result callbacks run before any capture lock is held.
        let result_displays = registry
            .map(|registry| {
                ToolPresentation::history_results_for_agent(
                    &self.session_id,
                    &self.agent_id,
                    messages,
                    registry,
                )
            })
            .unwrap_or_default();
        let mut state = lock_or_recover(&self.state);
        if !state.running || state.baseline_seeded {
            return;
        }
        state.seed_history(messages, &result_displays);
    }

    fn bind_preview(&self, handle: ToolPresentationHandle) {
        // Dispatch lock serializes preview replacements and clears around the provider callback;
        // the capture state lock is never held while calling into the handle.
        let mut dispatch = lock_or_recover(&self.preview);
        let latest = {
            let state = lock_or_recover(&self.state);
            if !state.running || !state.preview_active {
                return;
            }
            state.latest_preview.clone()
        };
        let previous = dispatch.handle.replace(handle.clone());
        dispatch.sent = None;
        if let Some(previous) = previous {
            if !previous.same_invocation(&handle) {
                previous.close_preview();
            }
        }
        if let Some(latest) = latest {
            dispatch.sent = Some(latest.clone());
            handle.set_preview(Some(latest));
        }
    }

    fn forward_preview(&self) {
        let mut dispatch = lock_or_recover(&self.preview);
        let Some(handle) = dispatch.handle.clone() else {
            return;
        };
        let latest = {
            let state = lock_or_recover(&self.state);
            if !state.running || !state.preview_active {
                return;
            }
            state.latest_preview.clone()
        };
        let Some(latest) = latest else {
            return;
        };
        if dispatch.sent.as_ref() == Some(&latest) {
            return;
        }
        dispatch.sent = Some(latest.clone());
        handle.set_preview(Some(latest));
    }

    fn retire_preview(&self) {
        let mut dispatch = lock_or_recover(&self.preview);
        {
            let mut state = lock_or_recover(&self.state);
            state.preview_active = false;
            state.latest_preview = None;
            state.latest_pending_space = false;
        }
        dispatch.sent = None;
        if let Some(handle) = dispatch.handle.take() {
            handle.close_preview();
        }
    }

    fn retire_preview_for(&self, sealed: &ToolPresentation) {
        if sealed.status == ToolPresentationStatus::Running {
            return;
        }
        let handle = {
            let mut dispatch = lock_or_recover(&self.preview);
            let matches = dispatch
                .handle
                .as_ref()
                .is_some_and(|handle| same_tool_invocation(&handle.snapshot(), sealed));
            if !matches {
                return;
            }
            let handle = dispatch
                .handle
                .take()
                .expect("matched preview handle must remain bound");
            dispatch.sent = None;
            {
                let mut state = lock_or_recover(&self.state);
                state.preview_active = false;
                state.latest_preview = None;
                state.latest_pending_space = false;
            }
            handle
        };
        handle.close_preview();
    }
}

impl ChildDisplaySink for ChildDisplayExecution {
    fn record(&self, event: ChildDisplayEvent<'_>) {
        let changed = lock_or_recover(&self.state).record(event);
        if changed {
            self.forward_preview();
        }
    }
}

const CHILD_DISPLAY_CAPTURE: StateKey<Arc<ChildDisplayExecution>> =
    StateKey::new("agent_runtime.child_display_capture");

pub(crate) fn seed_history(scope: &Scope, messages: &[DialogMessage]) {
    if let Ok(Some(execution)) = scope.get_inherited(&CHILD_DISPLAY_CAPTURE) {
        let registry = scope.service::<ToolRegistry>();
        execution.seed_history(messages, registry.as_deref());
    }
}


#[derive(Debug, Default, Clone, Copy)]
struct PartialCall {
    thinking: Option<usize>,
    answer: Option<usize>,
}
#[derive(Debug, Clone)]
struct ToolCallCapture {
    generation: u64,
    streamed: bool,
    reference: bool,
    presentation: Option<ToolPresentation>,
    presentation_bytes: usize,
}

#[derive(Debug)]
struct CaptureState {
    session_id: SessionId,
    agent_id: AgentId,
    generation: ChildDisplayGeneration,
    running: bool,
    preview_active: bool,
    task_summary: Option<String>,
    turn_id: TurnId,
    input_anchor: Option<TurnDisplayAnchor>,
    baseline_seeded: bool,
    baseline: Vec<SubagentMessage>,
    live: Vec<SubagentActivity>,
    live_tool_generations: Vec<Option<u64>>,
    active_tool_calls: HashMap<String, ToolCallCapture>,
    completed_tool_calls: HashSet<String>,
    next_tool_generation: u64,
    partial_call: Option<PartialCall>,
    latest_preview: Option<ToolPreview>,
    latest_pending_space: bool,
    retained_bytes: usize,
    truncated: bool,
}

fn preview_for_text(thinking: bool, message: String) -> ToolPreview {
    let (title, kind) = if thinking {
        ("Thinking", ToolPreviewKind::Thinking)
    } else {
        ("Answer", ToolPreviewKind::Answer)
    };
    ToolPreview {
        title: title.to_string(),
        message,
        max_lines: 1,
        kind,
    }
}

fn preview_for_tool(message: String) -> ToolPreview {
    ToolPreview {
        title: "Tool".to_string(),
        message,
        max_lines: 1,
        kind: ToolPreviewKind::Tool,
    }
}

impl CaptureState {
    fn new(
        session_id: &SessionId,
        agent_id: &AgentId,
        generation: ChildDisplayGeneration,
        task_summary: Option<String>,
        turn_id: TurnId,
        input_anchor: Option<TurnDisplayAnchor>,
        baseline: &[DialogMessage],
        baseline_seeded: bool,
        registry: Option<&ToolRegistry>,
    ) -> Self {
        let result_displays = if baseline_seeded {
            registry
                .map(|registry| {
                    ToolPresentation::history_results_for_agent(
                        session_id,
                        agent_id,
                        baseline,
                        registry,
                    )
                })
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };
        let mut state = Self {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            generation,
            running: true,
            preview_active: true,
            task_summary: None,
            turn_id,
            input_anchor: None,
            baseline_seeded,
            baseline: Vec::new(),
            live: Vec::new(),
            live_tool_generations: Vec::new(),
            active_tool_calls: HashMap::new(),
            completed_tool_calls: HashSet::new(),
            next_tool_generation: 1,
            partial_call: None,
            latest_preview: None,
            latest_pending_space: false,
            retained_bytes: size_of::<Self>(),
            truncated: false,
        };
        state.retained_bytes = state
            .retained_bytes
            .saturating_add(state.turn_id.0.len());

        if let Some(summary) = task_summary {
            let scalar_end = summary.char_indices().nth(MAX_TASK_SUMMARY_CHARS).map_or(summary.len(), |(index, _)| index);
            let clipped = &summary[..scalar_end];
            if clipped.len() < summary.len() {
                state.truncated = true;
            }
            if state.retained_bytes.saturating_add(clipped.len()) <= MAX_CAPTURE_BYTES {
                state.retained_bytes = state.retained_bytes.saturating_add(clipped.len());
                state.task_summary = Some(clipped.to_owned());
            } else {
                state.truncated = true;
            }
        }

        if let Some(anchor) = input_anchor {
            let bytes = anchor_size(&anchor);
            if state.retained_bytes.saturating_add(bytes) <= MAX_CAPTURE_BYTES {
                state.retained_bytes = state.retained_bytes.saturating_add(bytes);
                state.input_anchor = Some(anchor);
            } else {
                state.truncated = true;
            }
        }

        if baseline_seeded {
            let byte_limit =
                MAX_BASELINE_BYTES.min(MAX_CAPTURE_BYTES.saturating_sub(state.retained_bytes));
            let (projected, truncated) = project_history_with_limits(
                session_id,
                agent_id,
                baseline,
                None,
                byte_limit,
                MAX_BASELINE_ITEMS,
                &result_displays,
            );
            state.truncated |= truncated;
            for message in projected {
                state.retained_bytes = state
                    .retained_bytes
                    .saturating_add(message_size(&message));
                state.baseline.push(message);
            }
        }
        state
    }

    fn seed_history(
        &mut self,
        messages: &[DialogMessage],
        result_displays: &BTreeMap<usize, ToolResultDisplay>,
    ) {
        if !self.running || self.baseline_seeded {
            return;
        }
        let byte_limit =
            MAX_BASELINE_BYTES.min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes));
        let (projected, truncated) = project_history_with_limits(
            &self.session_id,
            &self.agent_id,
            messages,
            Some(&self.turn_id),
            byte_limit,
            MAX_BASELINE_ITEMS,
            result_displays,
        );
        self.truncated |= truncated;
        for message in projected {
            self.retained_bytes = self
                .retained_bytes
                .saturating_add(message_size(&message));
            self.baseline.push(message);
        }
        self.baseline_seeded = true;
    }

    fn set_input_anchor(&mut self, anchor: Option<TurnDisplayAnchor>) {
        if !self.running || self.input_anchor.is_some() {
            return;
        }
        let Some(anchor) = anchor else {
            return;
        };
        let bytes = anchor_size(&anchor);
        if self.retained_bytes.saturating_add(bytes) <= MAX_CAPTURE_BYTES {
            self.retained_bytes = self.retained_bytes.saturating_add(bytes);
            self.input_anchor = Some(anchor);
        } else {
            self.truncated = true;
        }
    }

    fn clear_for_idle(&mut self) {
        self.running = false;
        self.preview_active = false;
        self.task_summary = None;
        self.turn_id = TurnId::new(String::new());
        self.input_anchor = None;
        self.baseline_seeded = true;
        self.baseline = Vec::new();
        self.live = Vec::new();
        self.live_tool_generations = Vec::new();
        self.active_tool_calls = HashMap::new();
        self.completed_tool_calls = HashSet::new();
        self.next_tool_generation = 1;
        self.partial_call = None;
        self.latest_preview = None;
        self.latest_pending_space = false;
        self.retained_bytes = size_of::<Self>();
        self.truncated = false;
    }

    fn record(&mut self, event: ChildDisplayEvent<'_>) -> bool {
        if !self.running {
            return false;
        }
        match event {
            ChildDisplayEvent::Input(text) => {
                self.push_message(Role::User, text, true);
                false
            }
            ChildDisplayEvent::System(text) => {
                self.push_message(Role::System, text, false);
                false
            }
            ChildDisplayEvent::Thinking(text) => {
                let changed = self.append_preview_text(true, text);
                self.append_partial(true, text);
                changed
            }
            ChildDisplayEvent::Answer(text) => {
                let changed = self.append_preview_text(false, text);
                self.append_partial(false, text);
                changed
            }
            ChildDisplayEvent::Completed(message) => {
                let changed = self.preview_completed(message);
                self.completed(message);
                changed
            }
            ChildDisplayEvent::Error(message) => {
                self.error(message);
                false
            }
            ChildDisplayEvent::ToolStarted { event, presentation } => {
                self.tool_started(event, presentation)
            }
            ChildDisplayEvent::ToolChunk { event, presentation } => {
                self.tool_chunk(event, presentation)
            }
            ChildDisplayEvent::ToolCompleted { event, presentation } => {
                self.tool_completed(event, presentation)
            }
        }
    }

    fn set_preview_activity(&mut self, preview: ToolPreview) -> bool {
        if !self.preview_active || self.latest_preview.as_ref() == Some(&preview) {
            return false;
        }
        self.latest_preview = Some(preview);
        true
    }

    fn append_preview_text(&mut self, thinking: bool, fragment: &str) -> bool {
        if fragment.is_empty() {
            return false;
        }
        let expected_kind = if thinking {
            ToolPreviewKind::Thinking
        } else {
            ToolPreviewKind::Answer
        };
        let same_kind = self
            .latest_preview
            .as_ref()
            .is_some_and(|preview| preview.kind == expected_kind);
        if !same_kind {
            let sanitized = preview_text_tail(fragment);
            if sanitized.is_empty() {
                return false;
            }
            self.latest_pending_space = false;
            return self.set_preview_activity(preview_for_text(thinking, sanitized));
        }
        let Some(existing) = self.latest_preview.as_ref() else {
            return false;
        };
        let mut text = existing.message.clone();
        let mut pending_space = self.latest_pending_space;
        append_preview_fragment(&mut text, &mut pending_space, fragment);
        self.latest_pending_space = pending_space;
        self.set_preview_activity(preview_for_text(thinking, text))
    }

    fn set_latest_preview_tool(&mut self, name: &str) -> bool {
        let name = preview_tool_name(name);
        if name.is_empty() {
            return false;
        }
        self.latest_pending_space = false;
        self.set_preview_activity(preview_for_tool(name))
    }

    fn preview_completed(&mut self, message: &DialogMessage) -> bool {
        if message.role != Role::Assistant || message.content.is_empty() {
            return false;
        }
        let text = preview_text_tail(&message.content);
        if text.is_empty() {
            return false;
        }
        self.latest_pending_space = false;
        self.set_preview_activity(preview_for_text(false, text))
    }

    fn remember_completed_tool_call(&mut self, call_id: &str) {
        if self.completed_tool_calls.contains(call_id)
            || self.completed_tool_calls.len() >= MAX_CAPTURE_ITEMS
        {
            return;
        }
        let bytes = size_of::<String>().saturating_add(call_id.len());
        if self.retained_bytes.saturating_add(bytes) <= MAX_CAPTURE_BYTES {
            self.retained_bytes = self.retained_bytes.saturating_add(bytes);
            self.completed_tool_calls.insert(call_id.to_owned());
        } else {
            self.truncated = true;
        }
    }

    fn item_count(&self) -> usize {
        self.baseline.len().saturating_add(self.live.len())
    }

    fn push_message(&mut self, role: Role, text: &str, is_input: bool) {
        let mut anchor = if is_input {
            self.input_anchor.take()
        } else {
            None
        };
        if let Some(input_anchor) = anchor.as_ref() {
            self.retained_bytes = self
                .retained_bytes
                .saturating_sub(anchor_size(input_anchor));
            if !input_anchor.is_valid_for_message(&DialogMessage::user(String::new(), 0)) {
                anchor = None;
            }
        }
        self.push_activity_message(role, text, anchor);
    }

    fn push_injected_message(&mut self, role: Role, text: &str) {
        self.push_activity_message(role, text, None);
    }

    fn push_activity_message(
        &mut self,
        role: Role,
        text: &str,
        anchor: Option<TurnDisplayAnchor>,
    ) {
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(size_of::<SubagentMessage>())
            .saturating_add(anchor.as_ref().map_or(0, anchor_size));
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return;
        }
        let available = MAX_ITEM_BYTES
            .saturating_sub(base_size)
            .min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes.saturating_add(base_size)));
        let content = prefix(text, available);
        if content.len() < text.len() {
            self.truncated = true;
        }
        let message = SubagentMessage {
            role,
            content: content.to_owned(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor,
            presentation: None,
        };
        let activity = SubagentActivity::Message(message);
        let bytes = activity_size(&activity);
        if self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES {
            self.truncated = true;
            return;
        }
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
        self.live.push(activity);
        self.live_tool_generations.push(None);
    }

    fn append_partial(&mut self, thinking: bool, text: &str) {
        if text.is_empty() {
            return;
        }
        let index = self
            .partial_call
            .and_then(|call| if thinking { call.thinking } else { call.answer });
        if let Some(index) = index {
            if self.append_partial_text(index, thinking, text) {
                return;
            }
        }

        let activity = if thinking {
            TextActivity::Thinking
        } else {
            TextActivity::Answer
        };
        if let Some(index) = self.push_text_activity(activity, text) {
            let call = self.partial_call.get_or_insert_with(PartialCall::default);
            if thinking {
                call.thinking = Some(index);
            } else {
                call.answer = Some(index);
            }
        }
    }

    fn append_partial_text(&mut self, index: usize, thinking: bool, text: &str) -> bool {
        let Some(activity) = self.live.get(index) else {
            return false;
        };
        let text_len = match (thinking, activity) {
            (true, SubagentActivity::Thinking(text))
            | (false, SubagentActivity::Answer(text)) => text.len(),
            _ => return false,
        };
        let fixed_size = activity_size(activity).saturating_sub(text_len);
        let max_total = MAX_ITEM_BYTES.saturating_sub(fixed_size).min(
            MAX_CAPTURE_BYTES
                .saturating_sub(self.retained_bytes.saturating_sub(text_len)),
        );
        let appended = prefix(text, max_total.saturating_sub(text_len));
        if appended.len() < text.len() {
            self.truncated = true;
        }
        if appended.is_empty() {
            return true;
        }
        match self.live.get_mut(index) {
            Some(SubagentActivity::Thinking(existing)) if thinking => {
                existing.push_str(appended)
            }
            Some(SubagentActivity::Answer(existing)) if !thinking => {
                existing.push_str(appended)
            }
            _ => return false,
        }
        self.retained_bytes = self.retained_bytes.saturating_add(appended.len());
        true
    }

    fn push_text_activity(&mut self, kind: TextActivity, text: &str) -> Option<usize> {
        let base_size =
            size_of::<SubagentActivity>().saturating_add(size_of::<Option<u64>>());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return None;
        }
        let available = MAX_ITEM_BYTES
            .saturating_sub(base_size)
            .min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes.saturating_add(base_size)));
        let content = prefix(text, available);
        if content.len() < text.len() {
            self.truncated = true;
        }
        let activity = match kind {
            TextActivity::Thinking => SubagentActivity::Thinking(content.to_owned()),
            TextActivity::Answer => SubagentActivity::Answer(content.to_owned()),
            TextActivity::Error => SubagentActivity::Error(content.to_owned()),
        };
        let bytes = activity_size(&activity);
        if self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES {
            self.truncated = true;
            return None;
        }
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
        self.live.push(activity);
        self.live_tool_generations.push(None);
        Some(self.live.len() - 1)
    }

    fn completed(&mut self, message: &DialogMessage) {
        let partial = self.partial_call.take().unwrap_or_default();
        let streamed_thinking = partial.thinking.and_then(|index| match self.live.get(index) {
            Some(SubagentActivity::Thinking(text)) if !text.is_empty() => Some(text.clone()),
            _ => None,
        });
        if dialog_message_size(message) > MAX_ITEM_BYTES {
            self.truncated = true;
            return;
        }

        let mut projected =
            SubagentMessage::from_dialog_for(&self.session_id, &self.agent_id, message);
        let merge_thinking = message.role == Role::Assistant
            && streamed_thinking.is_some()
            && projected.thinking.is_none();
        if merge_thinking {
            projected.thinking = streamed_thinking.map(|text| ThinkingDisplay {
                turn_id: self.turn_id.clone(),
                text,
            });
        }
        let activity = SubagentActivity::Message(projected);
        let bytes = activity_size(&activity);
        let mut replaced = Vec::with_capacity(2);
        if let Some(index) = partial.answer {
            replaced.push(index);
        }
        if message.role == Role::Assistant {
            if let Some(index) = partial.thinking {
                replaced.push(index);
            }
        }
        replaced.sort_unstable();
        replaced.dedup();
        let released_bytes = replaced.iter().fold(0usize, |total, index| {
            total.saturating_add(self.live.get(*index).map_or(0, activity_size))
        });
        let final_count = self
            .item_count()
            .saturating_sub(replaced.len())
            .saturating_add(1);
        if bytes > MAX_ITEM_BYTES
            || final_count > MAX_CAPTURE_ITEMS
            || self
                .retained_bytes
                .saturating_sub(released_bytes)
                .saturating_add(bytes)
                > MAX_CAPTURE_BYTES
        {
            self.truncated = true;
            return;
        }

        if let Some(position) = replaced.first().copied() {
            for index in replaced.iter().rev().copied() {
                self.remove_live(index);
            }
            self.live.insert(position, activity);
            self.live_tool_generations.insert(position, None);
        } else {
            self.live.push(activity);
            self.live_tool_generations.push(None);
        }
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
    }

    fn error(&mut self, message: &str) {
        if !matches!(message, "Subagent failed" | "Subagent cancelled") {
            return;
        }
        if let Some(SubagentActivity::Error(previous)) = self.live.last() {
            if !previous.is_empty() && message.starts_with(previous) {
                return;
            }
        }
        self.partial_call = None;
        self.push_text_activity(TextActivity::Error, message);
    }

    fn tool_started(
        &mut self,
        event: &rcode_protocol::ToolCallStartedEvent,
        presentation: Option<&ToolPresentation>,
    ) -> bool {
        let call_id = event.call.id.as_str();
        let duplicate_start = self.active_tool_calls.contains_key(call_id);
        let preview_changed = if !duplicate_start {
            self.set_latest_preview_tool(&event.call.name)
        } else {
            false
        };
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return preview_changed;
        }
        self.begin_tool_call(call_id, presentation);
        let reference = self
            .active_tool_calls
            .get(call_id)
            .is_some_and(|capture| capture.reference)
            || presentation.is_some_and(presentation_is_reference);
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(call_id.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return preview_changed;
        }
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return preview_changed;
        }
        let room = total_cap.saturating_sub(base_size);
        let presentation_budget = (room / 2).min(MAX_ACTIVITY_PRESENTATION_BYTES);
        let (activity_presentation, clipped_presentation) = match presentation {
            Some(snapshot) => match bounded_presentation(
                snapshot,
                reference,
                presentation_budget,
                Some(presentation_budget),
            ) {
                Some((snapshot, clipped)) => (Some(snapshot), clipped),
                None => (None, true),
            },
            None => (None, false),
        };
        if clipped_presentation {
            self.truncated = true;
        }
        let presentation_bytes = activity_presentation
            .as_ref()
            .map_or(0, tool_presentation_size);
        let available = room.saturating_sub(presentation_bytes);
        let name = prefix(&event.call.name, available);
        if name.len() < event.call.name.len() {
            self.truncated = true;
        }
        let _ = self.push_activity(SubagentActivity::ToolStarted {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            presentation: activity_presentation,
        });
        preview_changed
    }

    fn tool_chunk(
        &mut self,
        event: &rcode_protocol::ToolOutputChunkEvent,
        presentation: Option<&ToolPresentation>,
    ) -> bool {
        if event.call_id.len().saturating_add(event.stream.len()) > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return false;
        }
        let had_active_call = self.active_tool_calls.contains_key(&event.call_id);
        let Some(generation) = self.current_tool_call_generation(&event.call_id, presentation)
        else {
            return false;
        };
        let preview_changed = if !had_active_call {
            presentation
                .map(|snapshot| self.set_latest_preview_tool(&snapshot.name))
                .unwrap_or(false)
        } else {
            false
        };
        let reference = self
            .active_tool_calls
            .get(&event.call_id)
            .is_some_and(|capture| capture.reference)
            || presentation.is_some_and(presentation_is_reference);
        if reference {
            // Reference presentations never carry bridge content or chunks into a parent view.
            return preview_changed;
        }
        if event.chunk.is_empty() {
            return preview_changed;
        }
        let last_index = self.live.len().checked_sub(1).filter(|index| {
            self.live_tool_generations.get(*index) == Some(&Some(generation))
                && matches!(
                    self.live.get(*index),
                    Some(SubagentActivity::ToolChunk { call_id, stream, .. })
                        if call_id == &event.call_id && stream == &event.stream
                )
        });
        if let Some(index) = last_index {
            if self.append_tool_chunk(index, &event.chunk, presentation, false) {
                self.mark_tool_call_streamed(&event.call_id, generation);
            }
            return preview_changed;
        }
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(event.call_id.len())
            .saturating_add(event.stream.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return preview_changed;
        }
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return preview_changed;
        }
        let room = total_cap.saturating_sub(base_size);
        let presentation_budget = (room / 2).min(MAX_ACTIVITY_PRESENTATION_BYTES);
        let (activity_presentation, clipped_presentation) = match presentation {
            Some(snapshot) => match bounded_presentation(
                snapshot,
                false,
                presentation_budget,
                Some(presentation_budget),
            ) {
                Some((snapshot, clipped)) => (Some(snapshot), clipped),
                None => (None, true),
            },
            None => (None, false),
        };
        if clipped_presentation {
            self.truncated = true;
        }
        let presentation_bytes = activity_presentation
            .as_ref()
            .map_or(0, tool_presentation_size);
        let available = room.saturating_sub(presentation_bytes);
        let text = prefix(&event.chunk, available);
        if text.len() < event.chunk.len() {
            self.truncated = true;
        }
        if text.is_empty() {
            return preview_changed;
        }
        let activity = SubagentActivity::ToolChunk {
            call_id: event.call_id.clone(),
            stream: event.stream.clone(),
            text: text.to_owned(),
            presentation: activity_presentation,
        };
        if self.push_activity_with_tool_generation(activity, Some(generation)) {
            self.mark_tool_call_streamed(&event.call_id, generation);
        }
        preview_changed
    }

    fn append_tool_chunk(
        &mut self,
        index: usize,
        text: &str,
        presentation: Option<&ToolPresentation>,
        reference: bool,
    ) -> bool {
        let (call_id_len, stream_len, existing_len, existing_presentation) =
            match self.live.get(index) {
                Some(SubagentActivity::ToolChunk {
                    call_id,
                    stream,
                    text,
                    presentation,
                }) => (
                    call_id.len(),
                    stream.len(),
                    text.len(),
                    presentation.clone(),
                ),
                _ => return false,
            };
        let old_size = activity_size(&self.live[index]);
        let base_overhead = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(call_id_len)
            .saturating_add(stream_len);
        let capture_available = MAX_CAPTURE_BYTES
            .saturating_sub(self.retained_bytes.saturating_sub(old_size));
        let activity_budget = MAX_ITEM_BYTES.min(capture_available);
        if base_overhead.saturating_add(existing_len) > activity_budget {
            return false;
        }
        let available_total = activity_budget.saturating_sub(base_overhead);
        let (new_presentation, clipped_presentation) = if let Some(snapshot) = presentation {
            let budget = (available_total.saturating_sub(existing_len) / 2)
                .min(MAX_ACTIVITY_PRESENTATION_BYTES);
            match bounded_presentation(snapshot, reference, budget, Some(budget)) {
                Some((snapshot, clipped)) => (Some(snapshot), clipped),
                None => (existing_presentation, true),
            }
        } else {
            (existing_presentation, false)
        };
        if clipped_presentation {
            self.truncated = true;
        }
        let presentation_bytes = new_presentation
            .as_ref()
            .map_or(0, tool_presentation_size);
        let max_text_bytes = available_total.saturating_sub(presentation_bytes);
        if max_text_bytes < existing_len {
            return false;
        }
        let appended = prefix(text, max_text_bytes - existing_len);
        if appended.len() < text.len() {
            self.truncated = true;
        }
        if appended.is_empty() {
            return false;
        }
        let new_size = base_overhead
            .saturating_add(existing_len)
            .saturating_add(appended.len())
            .saturating_add(presentation_bytes);
        if new_size > activity_budget {
            return false;
        }
        if let Some(SubagentActivity::ToolChunk {
            text: existing,
            presentation: slot,
            ..
        }) = self.live.get_mut(index)
        {
            existing.push_str(appended);
            *slot = new_presentation;
        }
        self.retained_bytes = self
            .retained_bytes
            .saturating_sub(old_size)
            .saturating_add(new_size);
        true
    }

    fn replace_tool_activity_presentations(
        &mut self,
        updates: Vec<(usize, usize)>,
        presentation: &ToolPresentation,
    ) -> bool {
        if updates.is_empty() {
            return false;
        }
        let new_bytes = tool_presentation_size(presentation);
        let old_total = updates
            .iter()
            .fold(0usize, |total, (_, old)| total.saturating_add(*old));
        let new_total = new_bytes.saturating_mul(updates.len());
        let all_retained = self
            .retained_bytes
            .saturating_sub(old_total)
            .saturating_add(new_total);
        let all_items_fit = updates.iter().all(|(index, old)| {
            activity_size(&self.live[*index])
                .saturating_sub(*old)
                .saturating_add(new_bytes)
                <= MAX_ITEM_BYTES
        });
        if all_items_fit && all_retained <= MAX_CAPTURE_BYTES {
            for (index, _) in updates {
                if let Some(slot) = tool_activity_presentation_slot(&mut self.live[index]) {
                    *slot = Some(presentation.clone());
                }
            }
            self.retained_bytes = all_retained;
            return true;
        }
        // Keep the newest retained rows authoritative while honoring item/capture budgets.
        self.truncated = true;
        let mut retained = self.retained_bytes;
        let mut updated = false;
        for (index, old) in updates.into_iter().rev() {
            let base = activity_size(&self.live[index]).saturating_sub(old);
            let item_fits = base.saturating_add(new_bytes) <= MAX_ITEM_BYTES;
            let next = retained.saturating_sub(old).saturating_add(new_bytes);
            if item_fits && next <= MAX_CAPTURE_BYTES {
                if let Some(slot) = tool_activity_presentation_slot(&mut self.live[index]) {
                    *slot = Some(presentation.clone());
                    retained = next;
                    updated = true;
                }
            } else if old > 0 {
                // Dropping an oversized stale presentation is preferable to keeping Running.
                if let Some(slot) = tool_activity_presentation_slot(&mut self.live[index]) {
                    *slot = None;
                    retained = retained.saturating_sub(old);
                    updated = true;
                }
            }
        }
        self.retained_bytes = retained;
        updated
    }

    /// Inserts one terminal background report as a new live child activity.
    ///
    /// Reports never replace the original backgrounded invocation row. Duplicate report
    /// identities and mismatched session/owner attribution are suppressed.
    fn insert_report_presentation(&mut self, presentation: &ToolPresentation) -> bool {
        if !self.running
            || presentation.is_root
            || presentation.session_id != self.session_id
            || presentation.agent_id != self.agent_id
            || !presentation
                .execution_id
                .starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
            || presentation.status == ToolPresentationStatus::Running
        {
            return false;
        }
        let duplicate = self
            .baseline
            .iter()
            .chain(self.live.iter().filter_map(|activity| match activity {
                SubagentActivity::Message(message) => Some(message),
                _ => None,
            }))
            .any(|message| {
                message
                    .presentation
                    .as_ref()
                    .is_some_and(|existing| existing.execution_id == presentation.execution_id)
            });
        if duplicate {
            return false;
        }
        let Some((bounded, clipped)) = bounded_presentation(
            presentation,
            false,
            MAX_ACTIVITY_PRESENTATION_BYTES,
            Some(MAX_ACTIVITY_PRESENTATION_BYTES),
        ) else {
            self.truncated = true;
            return false;
        };
        if clipped {
            self.truncated = true;
        }
        let activity = SubagentActivity::Message(SubagentMessage {
            role: Role::System,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(bounded),
        });
        self.push_activity(activity)
    }

    /// Applies an externally sealed terminal snapshot to every retained row of that exact
    /// invocation before its live handle is retired.
    fn apply_settled_tool_presentation(&mut self, sealed: &ToolPresentation) -> bool {
        if sealed
            .execution_id
            .starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
        {
            return false;
        }
        let Some((mut bounded, mut clipped)) = bounded_presentation(
            sealed,
            false,
            MAX_ACTIVITY_PRESENTATION_BYTES,
            None,
        ) else {
            self.truncated = true;
            return false;
        };
        let reference = bounded.mode == ToolPresentationMode::Reference;
        if !reference {
            if let Some(content) = sealed.content.as_deref() {
                if !content.is_empty() {
                    let remaining = MAX_ACTIVITY_PRESENTATION_BYTES
                        .saturating_sub(tool_presentation_size(&bounded));
                    let piece = prefix(content, remaining);
                    if piece.len() < content.len() {
                        bounded.truncated = true;
                        clipped = true;
                    }
                    if !piece.is_empty() {
                        bounded.content = Some(piece.to_owned());
                    }
                }
            }
        }
        if bounded.status != ToolPresentationStatus::Running {
            bounded.preview = None;
        }
        if clipped {
            self.truncated = true;
        }
        let mut updates = Vec::new();
        for (index, activity) in self.live.iter().enumerate() {
            let slot = match activity {
                SubagentActivity::ToolStarted {
                    presentation: slot, ..
                }
                | SubagentActivity::ToolChunk {
                    presentation: slot, ..
                }
                | SubagentActivity::ToolCompleted {
                    presentation: slot, ..
                } => slot,
                _ => continue,
            };
            let Some(existing) = slot.as_ref() else {
                // Without retained invocation identity, sealed result attachment cannot prove
                // provenance; leave the row independent rather than matching by bare call id.
                continue;
            };
            if !same_tool_invocation(existing, &bounded) {
                continue;
            }
            updates.push((index, tool_presentation_size(existing)));
        }
        self.replace_tool_activity_presentations(updates, &bounded)
    }

    fn tool_completed(
        &mut self,
        event: &rcode_protocol::ToolCallCompletedEvent,
        presentation: Option<&ToolPresentation>,
    ) -> bool {
        let call_id = event.result.call_id.as_str();
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return false;
        }
        let capture = self.remove_tool_call(call_id);
        let first_completion = !self.completed_tool_calls.contains(call_id);
        let preview_changed = if capture.is_none() && first_completion {
            // A rejection before start still exposes its tool name without inventing a start;
            // a duplicate completion never rolls the latest preview back to an older call.
            self.set_latest_preview_tool(&event.result.name)
        } else {
            false
        };
        self.remember_completed_tool_call(call_id);
        let tracked_reference = capture
            .as_ref()
            .is_some_and(|capture| capture.reference);
        let streamed = capture.as_ref().is_some_and(|capture| capture.streamed);
        let reference =
            tracked_reference || presentation.is_some_and(presentation_is_reference);
        let delegated = event.feedback == ToolFeedback::Delegated;
        if event.result.truncated {
            self.truncated = true;
        }
        let failed_reference_diagnostic =
            reference && event.result.is_error && !delegated;
        let result_content = if (reference && !failed_reference_diagnostic)
            || delegated
            || streamed
        {
            ""
        } else {
            event.result.output.as_str()
        };
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(call_id.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return preview_changed;
        }
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return preview_changed;
        }
        let room = total_cap.saturating_sub(base_size);

        let source_presentation = presentation;
        let mut completed_presentation = source_presentation.and_then(|snapshot| {
            bounded_presentation(
                snapshot,
                reference,
                room.min(MAX_ACTIVITY_PRESENTATION_BYTES),
                None,
            )
            .map(|(mut snapshot, _clipped)| {
                // Raw completion is not the authoritative sealed outcome: never synthesize a
                // terminal status, advance or retag revision, or attach premature result/preview.
                if snapshot.status != ToolPresentationStatus::Running {
                    let previous_status = snapshot.status;
                    snapshot.status = ToolPresentationStatus::Running;
                    if snapshot.summary == tool_presentation_status_label(previous_status) {
                        snapshot.summary = tool_presentation_status_label(
                            ToolPresentationStatus::Running,
                        )
                        .to_string();
                    }
                    snapshot.duration_ms = None;
                }
                snapshot.preview = None;
                snapshot.result_segments = Vec::new();
                snapshot.result_header_suffix = None;
                if reference {
                    snapshot.mode = ToolPresentationMode::Reference;
                }
                snapshot
            })
        });
        let mut presentation_bytes = completed_presentation
            .as_ref()
            .map_or(0, tool_presentation_size);
        if presentation_bytes > room {
            completed_presentation = None;
            presentation_bytes = 0;
            self.truncated = true;
        }
        let available = room.saturating_sub(presentation_bytes);
        let name = prefix(&event.result.name, available);
        let name_len = name.len();
        let content_room = available.saturating_sub(name_len);
        let presentation_content = if reference || delegated {
            None
        } else if !result_content.is_empty() {
            Some(result_content)
        } else if completed_presentation.is_some() {
            source_presentation.and_then(|snapshot| snapshot.content.as_deref())
        } else {
            None
        };
        let mut content_limit = content_room;
        let mut presentation_content_limit = 0usize;
        if completed_presentation.is_some() {
            if let Some(source_content) = presentation_content {
                if result_content.is_empty() {
                    presentation_content_limit = content_room.min(source_content.len());
                } else {
                    let half = content_room / 2;
                    presentation_content_limit = half;
                    content_limit = content_room - half;
                }
            }
        }
        let content = prefix(result_content, content_limit);
        let mut truncated = event.result.truncated
            || name.len() < event.result.name.len()
            || content.len() < result_content.len();
        let mut clipped_presentation = false;
        if let (Some(snapshot), Some(source_content)) =
            (completed_presentation.as_mut(), presentation_content)
        {
            if presentation_content_limit > 0 {
                let content_piece = prefix(source_content, presentation_content_limit);
                if content_piece.len() < source_content.len() {
                    snapshot.truncated = true;
                    clipped_presentation = true;
                }
                if !content_piece.is_empty() {
                    snapshot.content = Some(content_piece.to_owned());
                }
            }
        }
        if clipped_presentation {
            truncated = true;
        }
        if truncated {
            self.truncated = true;
        }
        let _ = self.push_activity(SubagentActivity::ToolCompleted {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            is_error: event.result.is_error,
            content: content.to_owned(),
            truncated,
            duration_ms: event.duration_ms,
            delegated,
            presentation: completed_presentation,
        });
        preview_changed
    }

    fn begin_tool_call(
        &mut self,
        call_id: &str,
        presentation: Option<&ToolPresentation>,
    ) -> Option<u64> {
        let prior = self.remove_tool_call(call_id);
        let prior_reference = prior.as_ref().is_some_and(|capture| capture.reference);
        let prior_presentation = prior.and_then(|capture| capture.presentation);
        let reference = prior_reference || presentation.is_some_and(presentation_is_reference);
        let metadata_source = match presentation {
            Some(snapshot) => Some(snapshot),
            None => prior_presentation.as_ref(),
        };
        let mut metadata = metadata_source.and_then(|snapshot| {
            bounded_presentation(
                snapshot,
                reference,
                MAX_ACTIVITY_PRESENTATION_BYTES,
                None,
            )
            .map(|(snapshot, _)| snapshot)
        });
        if let (Some(snapshot), Some(prior)) =
            (metadata.as_mut(), prior_presentation.as_ref())
        {
            extend_presentation_references(snapshot, &prior.references);
        }
        let base_bytes = size_of::<String>()
            .saturating_add(size_of::<ToolCallCapture>())
            .saturating_add(call_id.len());
        let mut presentation_bytes = metadata.as_ref().map_or(0, tool_presentation_size);
        let mut bytes = base_bytes.saturating_add(presentation_bytes);
        if self.active_tool_calls.len() >= MAX_CAPTURE_ITEMS
            || bytes > MAX_ITEM_BYTES
            || self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES
        {
            metadata = None;
            presentation_bytes = 0;
            bytes = base_bytes;
            self.truncated = true;
            if self.active_tool_calls.len() >= MAX_CAPTURE_ITEMS
                || bytes > MAX_ITEM_BYTES
                || self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES
            {
                return None;
            }
        }
        let generation = self.next_tool_generation;
        self.next_tool_generation = self.next_tool_generation.wrapping_add(1).max(1);
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
        self.active_tool_calls.insert(
            call_id.to_owned(),
            ToolCallCapture {
                generation,
                streamed: false,
                reference,
                presentation: metadata,
                presentation_bytes,
            },
        );
        Some(generation)
    }

    fn current_tool_call_generation(
        &mut self,
        call_id: &str,
        presentation: Option<&ToolPresentation>,
    ) -> Option<u64> {
        if self.active_tool_calls.contains_key(call_id) {
            self.update_tool_call_presentation(call_id, presentation);
            self.active_tool_calls
                .get(call_id)
                .map(|capture| capture.generation)
        } else {
            self.begin_tool_call(call_id, presentation)
        }
    }

    fn update_tool_call_presentation(
        &mut self,
        call_id: &str,
        presentation: Option<&ToolPresentation>,
    ) {
        let Some(existing) = self.active_tool_calls.get(call_id) else {
            return;
        };
        let reference =
            existing.reference || presentation.is_some_and(presentation_is_reference);
        if presentation.is_none() && reference == existing.reference {
            return;
        }
        let old_bytes = existing.presentation_bytes;
        let old_presentation = existing.presentation.clone();
        let mut new_presentation = if let Some(snapshot) = presentation {
            bounded_presentation(
                snapshot,
                reference,
                MAX_ACTIVITY_PRESENTATION_BYTES,
                None,
            )
            .map(|(snapshot, _)| snapshot)
            .or_else(|| old_presentation.clone())
        } else {
            old_presentation.clone()
        };
        if let (Some(new), Some(old)) =
            (new_presentation.as_mut(), old_presentation.as_ref())
        {
            extend_presentation_references(new, &old.references);
        }
        let new_bytes = new_presentation
            .as_ref()
            .map_or(0, tool_presentation_size);
        let fits = new_bytes <= MAX_ITEM_BYTES
            && self
                .retained_bytes
                .saturating_sub(old_bytes)
                .saturating_add(new_bytes)
                <= MAX_CAPTURE_BYTES;
        if let Some(capture) = self.active_tool_calls.get_mut(call_id) {
            capture.reference |= reference;
            if fits {
                self.retained_bytes = self
                    .retained_bytes
                    .saturating_sub(old_bytes)
                    .saturating_add(new_bytes);
                capture.presentation = new_presentation;
                capture.presentation_bytes = new_bytes;
            }
        }
    }

    fn mark_tool_call_streamed(&mut self, call_id: &str, generation: u64) {
        if let Some(capture) = self.active_tool_calls.get_mut(call_id) {
            if capture.generation == generation {
                capture.streamed = true;
            }
        }
    }

    fn remove_tool_call(&mut self, call_id: &str) -> Option<ToolCallCapture> {
        let capture = self.active_tool_calls.remove(call_id)?;
        let bytes = tool_call_capture_size(call_id, &capture);
        self.retained_bytes = self.retained_bytes.saturating_sub(bytes);
        Some(capture)
    }
    fn push_activity(&mut self, activity: SubagentActivity) -> bool {
        self.push_activity_with_tool_generation(activity, None)
    }

    fn push_activity_with_tool_generation(
        &mut self,
        activity: SubagentActivity,
        generation: Option<u64>,
    ) -> bool {
        let bytes = activity_size(&activity);
        if self.item_count() >= MAX_CAPTURE_ITEMS
            || bytes > MAX_ITEM_BYTES
            || self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES
        {
            self.truncated = true;
            return false;
        }
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
        self.live.push(activity);
        self.live_tool_generations.push(generation);
        true
    }

    fn remove_live(&mut self, index: usize) {
        if index >= self.live.len() {
            return;
        }
        let removed = self.live.remove(index);
        self.live_tool_generations.remove(index);
        self.retained_bytes = self
            .retained_bytes
            .saturating_sub(activity_size(&removed));
        if let Some(partial) = self.partial_call.as_mut() {
            adjust_partial_index(&mut partial.thinking, index);
            adjust_partial_index(&mut partial.answer, index);
        }
    }
}

#[derive(Clone, Copy)]
enum TextActivity {
    Thinking,
    Answer,
    Error,
}

fn adjust_partial_index(index: &mut Option<usize>, removed: usize) {
    if let Some(current) = index {
        if *current == removed {
            *index = None;
        } else if *current > removed {
            *current -= 1;
        }
    }
}

fn append_preview_fragment(text: &mut String, pending_space: &mut bool, fragment: &str) {
    for character in fragment.chars() {
        if character.is_control() || character.is_whitespace() {
            if !text.is_empty() {
                *pending_space = true;
            }
        } else {
            if *pending_space {
                text.push(' ');
                *pending_space = false;
            }
            text.push(character);
        }
    }
    trim_preview_text_tail(text, MAX_PREVIEW_TEXT_TAIL_CHARS);
}

fn trim_preview_text_tail(text: &mut String, max_chars: usize) {
    let Some((start, _)) = text.char_indices().rev().nth(max_chars) else {
        return;
    };
    let start = start + text[start..].chars().next().unwrap().len_utf8();
    let start = start + text[start..].len() - text[start..].trim_start_matches(' ').len();
    text.drain(..start);
}

fn preview_text_tail(raw: &str) -> String {
    let mut text = String::new();
    let mut pending_space = false;
    append_preview_fragment(&mut text, &mut pending_space, raw);
    text
}

fn preview_tool_name(raw: &str) -> String {
    let mut name = String::new();
    let mut pending_space = false;
    let mut count = 0usize;
    for character in raw.chars() {
        if character.is_control() || character.is_whitespace() {
            if !name.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            if count >= MAX_PREVIEW_TOOL_NAME_CHARS {
                break;
            }
            name.push(' ');
            count += 1;
            pending_space = false;
        }
        if count >= MAX_PREVIEW_TOOL_NAME_CHARS {
            break;
        }
        name.push(character);
        count += 1;
    }
    name
}

fn prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn tool_presentation_metadata_display_size(value: &Value) -> usize {
    let Value::Object(object) = value else {
        return json_value_size(value);
    };
    object.iter().fold(2usize, |total, (key, value)| {
        if matches!(
            key.as_str(),
            "provider_extra" | "display_eligible" | "display_id"
        ) {
            total
        } else {
            total
                .saturating_add(key.len())
                .saturating_add(3)
                .saturating_add(json_value_size(value))
                .saturating_add(1)
        }
    })
}

fn dialog_message_size(message: &DialogMessage) -> usize {
    let reference_tool = message.role == Role::Tool
        && message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .and_then(|value| value.get("mode"))
            .and_then(Value::as_str)
            == Some("reference");
    let mut bytes = size_of::<SubagentMessage>().saturating_add(if reference_tool {
        0
    } else {
        message.content.len()
    });
    if message.role == Role::Assistant {
        for call in &message.tool_calls {
            bytes = bytes
                .saturating_add(size_of::<String>())
                .saturating_add(call.name.len());
        }
        if let Some(value) = message.extra.get(THINKING_DISPLAY_KEY) {
            bytes = bytes.saturating_add(json_value_size(value));
        }
    }
    if message.role == Role::Tool {
        if let Some(value) = message.extra.get(TOOL_PRESENTATION_KEY) {
            bytes = bytes.saturating_add(tool_presentation_metadata_display_size(value));
        }
    }
    if let Some(value) = message
        .extra
        .get(rcode_protocol::TURN_DISPLAY_ANCHOR_KEY)
    {
        bytes = bytes.saturating_add(json_value_size(value));
    }
    bytes
}

fn message_size(message: &SubagentMessage) -> usize {
    let mut bytes = size_of::<SubagentMessage>().saturating_add(message.content.len());
    for name in &message.tool_call_names {
        bytes = bytes
            .saturating_add(size_of::<String>())
            .saturating_add(name.len());
    }
    if let Some(thinking) = message.thinking.as_ref() {
        bytes = bytes
            .saturating_add(size_of::<ThinkingDisplay>())
            .saturating_add(thinking.turn_id.0.len())
            .saturating_add(thinking.text.len());
    }
    if let Some(anchor) = message.anchor.as_ref() {
        bytes = bytes.saturating_add(anchor_size(anchor));
    }
    if let Some(presentation) = message.presentation.as_ref() {
        bytes = bytes.saturating_add(tool_presentation_size(presentation));
    }
    bytes
}

fn clip_projected_markdown(message: &mut SubagentMessage, limit: usize) -> bool {
    let segments = {
        let Some(presentation) = message.presentation.as_mut() else {
            return false;
        };
        std::mem::take(&mut presentation.result_segments)
    };
    if segments.is_empty() {
        return false;
    }
    let base = message_size(message);
    if base > limit {
        if let Some(presentation) = message.presentation.as_mut() {
            presentation.result_segments = segments;
        }
        return false;
    }
    let mut available = limit.saturating_sub(base);
    let mut retained = Vec::new();
    let mut clipped = false;
    for segment in segments {
        if segment.text.is_empty() {
            continue;
        }
        if available == 0 {
            clipped = true;
            break;
        }
        let piece = prefix(&segment.text, available);
        let piece_clipped = piece.len() < segment.text.len();
        if !piece.is_empty() {
            available -= piece.len();
            retained.push(ToolResultSegment {
                format: segment.format, text: piece.to_owned(),
                max_lines: segment.max_lines,
            });
        }
        if piece_clipped {
            clipped = true;
            break;
        }
    }
    if let Some(presentation) = message.presentation.as_mut() {
        if clipped {
            presentation.truncated = true;
        }
        presentation.result_segments = retained;
    }
    clipped
}

fn project_history_with_limits(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
    current_turn: Option<&TurnId>,
    max_bytes: usize,
    max_items: usize,
    result_displays: &BTreeMap<usize, ToolResultDisplay>,
) -> (Vec<SubagentMessage>, bool) {
    let mut projected = Vec::with_capacity(messages.len().min(max_items));
    let mut retained_bytes = 0usize;
    let mut truncated = false;

    for (index, message) in messages.iter().enumerate().rev() {
        if message.role == Role::User
            && current_turn.is_some_and(|turn_id| {
                message.turn_display_anchor().is_some_and(|anchor| {
                    &anchor.turn_id == turn_id
                        && anchor.kind == TurnDisplayAnchorKind::ExecutionInput
                })
            })
        {
            continue;
        }

        let estimated_bytes = dialog_message_size(message);
        if projected.len() >= max_items
            || estimated_bytes > MAX_ITEM_BYTES
            || retained_bytes.saturating_add(estimated_bytes) > max_bytes
        {
            truncated = true;
            continue;
        }
        let mut display_message =
            SubagentMessage::from_dialog_for(session_id, agent_id, message);
        if let Some(presentation) = display_message.presentation.as_mut() {
            if let Some(display) = result_displays.get(&index) {
                if presentation.mode != ToolPresentationMode::Reference {
                    presentation.set_result_display(Some(display.clone()));
                }
            }
        }
        let allowed = MAX_ITEM_BYTES.min(max_bytes.saturating_sub(retained_bytes));
        let mut bytes = message_size(&display_message);
        if bytes > allowed && clip_projected_markdown(&mut display_message, allowed) {
            truncated = true;
            bytes = message_size(&display_message);
        }
        if bytes > MAX_ITEM_BYTES || retained_bytes.saturating_add(bytes) > max_bytes {
            truncated = true;
            continue;
        }
        retained_bytes = retained_bytes.saturating_add(bytes);
        projected.push(display_message);
    }
    projected.reverse();
    (projected, truncated)
}

fn presentation_is_reference(presentation: &ToolPresentation) -> bool {
    presentation.mode == ToolPresentationMode::Reference
}

fn same_tool_invocation(left: &ToolPresentation, right: &ToolPresentation) -> bool {
    left.session_id == right.session_id
        && left.agent_id == right.agent_id
        && left.turn_id == right.turn_id
        && left.execution_id == right.execution_id
        && left.call_id == right.call_id
        && left.name == right.name
        && left.is_root == right.is_root
        && left.parent_execution_id == right.parent_execution_id
}

fn tool_activity_presentation_slot(
    activity: &mut SubagentActivity,
) -> Option<&mut Option<ToolPresentation>> {
    match activity {
        SubagentActivity::ToolStarted {
            presentation: slot,
            ..
        }
        | SubagentActivity::ToolChunk {
            presentation: slot,
            ..
        }
        | SubagentActivity::ToolCompleted {
            presentation: slot,
            ..
        } => Some(slot),
        _ => None,
    }
}

pub(crate) fn tool_presentation_status_label(status: ToolPresentationStatus) -> &'static str {
    match status {
        ToolPresentationStatus::Running => "running",
        ToolPresentationStatus::Succeeded => "succeeded",
        ToolPresentationStatus::Failed => "failed",
        ToolPresentationStatus::Cancelled => "cancelled",
        ToolPresentationStatus::OutcomeUnknown => "outcome_unknown",
        ToolPresentationStatus::Backgrounded => "backgrounded",
    }
}

fn tool_preview_size(preview: &ToolPreview) -> usize {
    size_of::<ToolPreview>()
        .saturating_add(preview.title.len())
        .saturating_add(preview.message.len())
}

fn tool_presentation_base_size(presentation: &ToolPresentation) -> usize {
    let mut bytes = size_of::<ToolPresentation>()
        .saturating_add(presentation.session_id.0.len())
        .saturating_add(presentation.agent_id.0.len())
        .saturating_add(presentation.turn_id.0.len())
        .saturating_add(presentation.execution_id.len())
        .saturating_add(presentation.call_id.len())
        .saturating_add(presentation.name.len())
        .saturating_add(presentation.title.len())
        .saturating_add(presentation.target.as_ref().map_or(0, String::len))
        .saturating_add(presentation.summary.len())
        .saturating_add(
            presentation
                .parent_execution_id
                .as_ref()
                .map_or(0, String::len),
        )
        .saturating_add(
            presentation
                .result_header_suffix
                .as_ref()
                .map_or(0, String::len),
        );
    if let Some(preview) = presentation.preview.as_ref() {
        bytes = bytes.saturating_add(tool_preview_size(preview));
    }
    for reference in &presentation.references {
        bytes = bytes
            .saturating_add(size_of::<ToolReference>())
            .saturating_add(match reference {
                ToolReference::Subagent { child_agent_id } => child_agent_id.0.len(),
            });
    }
    for execution_id in &presentation.consumed_report_execution_ids {
        bytes = bytes.saturating_add(execution_id.len());
    }
    bytes
}

fn tool_presentation_size(presentation: &ToolPresentation) -> usize {
    presentation
        .result_segments
        .iter()
        .fold(
            tool_presentation_base_size(presentation)
                .saturating_add(presentation.content.as_ref().map_or(0, String::len)),
            |bytes, segment| bytes.saturating_add(segment.text.len()),
        )
}

fn bounded_presentation(
    presentation: &ToolPresentation,
    force_reference: bool,
    max_bytes: usize,
    content_limit: Option<usize>,
) -> Option<(ToolPresentation, bool)> {
    let reference = force_reference || presentation_is_reference(presentation);
    let mut copy = ToolPresentation {
        session_id: presentation.session_id.clone(),
        agent_id: presentation.agent_id.clone(),
        turn_id: presentation.turn_id.clone(),
        execution_id: presentation.execution_id.clone(),
        call_id: presentation.call_id.clone(),
        name: presentation.name.clone(),
        title: presentation.title.clone(),
        target: presentation.target.clone(),
        summary: presentation.summary.clone(),
        is_root: presentation.is_root,
        truncated: presentation.truncated,
        revision: presentation.revision,
        mode: if reference {
            ToolPresentationMode::Reference
        } else {
            presentation.mode
        },
        status: presentation.status,
        references: presentation.references.clone(),
        parent_execution_id: presentation.parent_execution_id.clone(),
        content: None,
        duration_ms: presentation.duration_ms,
        turn_interval: presentation.turn_interval.clone(),
        preview: presentation.preview.clone(),
        result_segments: Vec::new(),
        result_header_suffix: if reference {
            None
        } else {
            presentation.result_header_suffix.clone()
        },
        hook_rewritten: presentation.hook_rewritten,
        consumed_report_execution_ids: presentation.consumed_report_execution_ids.clone(),
    };
    let base = tool_presentation_base_size(&copy);
    if base > max_bytes {
        return None;
    }
    let mut clipped = false;
    if !reference {
        let mut used = base;
        if let (Some(limit), Some(content)) =
            (content_limit, presentation.content.as_deref())
        {
            let limit = limit.min(max_bytes.saturating_sub(used));
            if limit > 0 && !content.is_empty() {
                let piece = prefix(content, limit);
                if piece.len() < content.len() {
                    copy.truncated = true;
                    clipped = true;
                }
                used = used.saturating_add(piece.len());
                copy.content = Some(piece.to_owned());
            }
        }
        for segment in &presentation.result_segments {
            if segment.text.is_empty() {
                continue;
            }
            let remaining = max_bytes.saturating_sub(used);
            if remaining == 0 {
                copy.truncated = true;
                clipped = true;
                break;
            }
            let piece = prefix(&segment.text, remaining);
            let piece_clipped = piece.len() < segment.text.len();
            if !piece.is_empty() {
                used = used.saturating_add(piece.len());
                copy.result_segments.push(ToolResultSegment {
                    format: segment.format, text: piece.to_owned(),
                    max_lines: segment.max_lines,
                });
            }
            if piece_clipped {
                copy.truncated = true;
                clipped = true;
                break;
            }
        }
    }
    Some((copy, clipped))
}

fn extend_presentation_references(
    target: &mut ToolPresentation,
    additional: &[ToolReference],
) {
    for reference in additional {
        if !target.references.contains(reference) {
            target.references.push(reference.clone());
        }
    }
}

fn tool_call_capture_size(call_id: &str, capture: &ToolCallCapture) -> usize {
    size_of::<String>()
        .saturating_add(size_of::<ToolCallCapture>())
        .saturating_add(call_id.len())
        .saturating_add(capture.presentation_bytes)
}

fn anchor_size(anchor: &TurnDisplayAnchor) -> usize {
    size_of::<TurnDisplayAnchor>()
        .saturating_add(anchor.session_id.0.len())
        .saturating_add(anchor.agent_id.0.len())
        .saturating_add(anchor.turn_id.0.len())
        .saturating_add(anchor.record_id.len())
        .saturating_add(anchor.root_record_id.len())
        .saturating_add(anchor.parent_record_id.as_ref().map_or(0, String::len))
        .saturating_add(
            anchor
                .parent_agent_id
                .as_ref()
                .map_or(0, |agent| agent.0.len()),
        )
}

fn activity_size(activity: &SubagentActivity) -> usize {
    let base = size_of::<SubagentActivity>().saturating_add(size_of::<Option<u64>>());
    base.saturating_add(match activity {
        SubagentActivity::Message(message) => message_size(message),
        SubagentActivity::Thinking(text)
        | SubagentActivity::Answer(text)
        | SubagentActivity::Error(text) => text.len(),
        SubagentActivity::ToolStarted {
            call_id,
            name,
            presentation,
        } => call_id
            .len()
            .saturating_add(name.len())
            .saturating_add(presentation.as_ref().map_or(0, tool_presentation_size)),
        SubagentActivity::ToolChunk {
            call_id,
            stream,
            text,
            presentation,
        } => call_id
            .len()
            .saturating_add(stream.len())
            .saturating_add(text.len())
            .saturating_add(presentation.as_ref().map_or(0, tool_presentation_size)),
        SubagentActivity::ToolCompleted {
            call_id,
            name,
            content,
            presentation,
            ..
        } => call_id
            .len()
            .saturating_add(name.len())
            .saturating_add(content.len())
            .saturating_add(presentation.as_ref().map_or(0, tool_presentation_size)),
    })
}

fn json_value_size(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(_) => 5,
        Value::Number(_) => 32,
        Value::String(text) => text.len().saturating_add(2),
        Value::Array(values) => values.iter().fold(2usize, |total, value| {
            total.saturating_add(json_value_size(value)).saturating_add(1)
        }),
        Value::Object(values) => values.iter().fold(2usize, |total, (key, value)| {
            total
                .saturating_add(key.len())
                .saturating_add(3)
                .saturating_add(json_value_size(value))
                .saturating_add(1)
        }),
    }
}


pub(crate) fn record(scope: &Scope, event: ChildDisplayEvent<'_>) {
    if let Ok(Some(sink)) = scope.get_inherited(&keys::CHILD_DISPLAY_SINK) {
        sink.record(event);
    }
}

/// Captures one verified ordinary committed injection in the inherited child display before its
/// committed event is published.
///
/// Only running child executions hold a capture; root executions and mandatory reports never
/// reach this path. The projected role and content match the settled history replay.
pub(crate) fn record_committed_injection(scope: &Scope, role: Role, content: &str) {
    if !matches!(role, Role::User | Role::System) {
        return;
    }
    if let Ok(Some(execution)) = scope.get_inherited(&CHILD_DISPLAY_CAPTURE) {
        let mut state = lock_or_recover(&execution.state);
        if state.running {
            state.push_injected_message(role, content);
        }
    }
}

/// Applies an authoritative sealed invocation snapshot to the inherited child display capture.
///
/// Called by settlement before retiring the live presentation handle, so retained start/chunk/
/// completion rows carry the exact terminal outcome instead of a stale Running snapshot. Report
/// presentations are inserted as independent new activity and never replace an invocation row.
pub(crate) fn apply_settled_presentation(scope: &Scope, presentation: &ToolPresentation) {
    if presentation
        .execution_id
        .starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
    {
        return;
    }
    if let Ok(Some(execution)) = scope.get_inherited(&CHILD_DISPLAY_CAPTURE) {
        lock_or_recover(&execution.state).apply_settled_tool_presentation(presentation);
        execution.retire_preview_for(presentation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{
        AgentId, BgTaskAck, BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskReport, BgTaskStatus,
        SessionId, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
        ToolCallStartedEvent, ToolOutputChunkEvent, ToolPresentation, ToolPresentationHints,
        ToolPresentationMode, ToolPresentationOwner, ToolPresentationStatus, ToolPreview,
        ToolPreviewKind, ToolReference, ToolRegistry, TurnId, BACKGROUND_TASK_ARGUMENT,
        BGTASK_RECORD_VERSION, BGTASK_REPORT_KEY,
    };
    use serde_json::Value;
    use std::collections::BTreeMap;

    fn tool_completed(
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: &str,
        name: &str,
        output: &str,
        is_error: bool,
        truncated: bool,
        feedback: ToolFeedback,
    ) -> ToolCallCompletedEvent {
        ToolCallCompletedEvent {
            session_id,
            agent_id,
            turn_id,
            result: ToolCallResult {
                call_id: call_id.to_owned(),
                name: name.to_owned(),
                output: output.to_owned(),
                is_error,
                truncated,
                images: Vec::new(),
            },
            duration_ms: 7,
            feedback,
        }
    }

    // Spec: AGT-API-05
    #[test]
    fn preview_tail_limits_unicode_scalars() {
        let mut text = "aé🦀e\u{301}".to_owned();
        trim_preview_text_tail(&mut text, 3);
        assert_eq!(text, "🦀e\u{301}");
        trim_preview_text_tail(&mut text, 0);
        assert!(text.is_empty());
    }

    #[test]
    fn scoped_answer_capture_replaces_stream_chunks_with_completed_message() {
        let root = Scope::new_root(ConfigDocument::new());
        let child_scope = root.fork();
        let child_turn = child_scope.fork();
        let sibling = root.fork();
        let child = AgentId::new("child-a".to_string());
        let baseline = [DialogMessage::system("inherited context", 1)];
        let displays = ChildDisplays::default();
        let guard = displays.begin(
            &SessionId::new("session-a".to_string()),
            child.clone(),
            Some("task summary".to_string()),
            TurnId::new("turn-a".to_string()),
            None,
            &baseline,
            true,
            None,
        );
        guard.attach(&child_scope);

        record(&child_turn, ChildDisplayEvent::Answer("partial "));
        record(&child_turn, ChildDisplayEvent::Answer("answer"));
        let completed = DialogMessage::assistant("corrected answer", Vec::new(), 2);
        record(&child_turn, ChildDisplayEvent::Completed(&completed));
        record(&sibling, ChildDisplayEvent::Answer("must not leak"));

        let display = displays.snapshot(&child);
        assert_eq!(display.task_summary.as_deref(), Some("task summary"));
        assert!(display.running);
        assert_eq!(display.messages.len(), 1);
        assert_eq!(display.messages[0].content, "inherited context");
        assert!(!display.truncated);
        assert!(matches!(display.live.as_slice(), [SubagentActivity::Message(message)]
            if message.content == "corrected answer"));

        let generation = display.generation;
        drop(guard);
        let idle = displays.snapshot(&child);
        assert!(!idle.running);
        assert!(idle.task_summary.is_none());
        assert!(idle.messages.is_empty());
        assert!(idle.live.is_empty());
        assert_eq!(idle.generation, generation);
        assert!(displays.is_current_generation(&child, &generation));
    }

    #[test]
    fn completed_execution_generation_is_retained_until_the_next_execution() {
        let root = Scope::new_root(ConfigDocument::new());
        let first_scope = root.fork();
        let second_scope = root.fork();
        let child = AgentId::new("child-generation".to_string());
        let displays = ChildDisplays::default();
        let initial = displays.snapshot(&child);
        assert!(!initial.running);
        assert!(initial.messages.is_empty());
        assert!(initial.live.is_empty());
        assert!(displays.is_current_generation(&child, &initial.generation));

        let first_guard = displays.begin(
            &SessionId::new("session-generation".to_string()),
            child.clone(),
            Some("first task".to_string()),
            TurnId::new("turn-first".to_string()),
            None,
            &[],
            true,
            None,
        );
        let first = displays.snapshot(&child);
        assert!(first.running);
        assert_ne!(first.generation, initial.generation);
        first_guard.attach(&first_scope);
        drop(first_guard);

        let idle = displays.snapshot(&child);
        assert!(!idle.running);
        assert_eq!(idle.generation, first.generation);
        assert!(displays.is_current_generation(&child, &first.generation));

        let second_guard = displays.begin(
            &SessionId::new("session-generation".to_string()),
            child.clone(),
            Some("second task".to_string()),
            TurnId::new("turn-second".to_string()),
            None,
            &[],
            true,
            None,
        );
        second_guard.attach(&second_scope);
        let second = displays.snapshot(&child);
        assert!(second.running);
        assert_ne!(second.generation, first.generation);
        assert!(!displays.is_current_generation(&child, &first.generation));
        assert!(displays.is_current_generation(&child, &second.generation));
        drop(second_guard);
    }

    #[test]
    fn forked_history_seeds_from_the_authoritative_history_without_duplicating_input() {
        let child = AgentId::new("child-seed".to_string());
        let parent = AgentId::new("parent-seed".to_string());
        let turn_id = TurnId::new("turn-seed".to_string());
        let anchor = TurnDisplayAnchor {
            session_id: SessionId::new("session-seed".to_string()),
            agent_id: child,
            turn_id: turn_id.clone(),
            record_id: "input-record".to_string(),
            root_record_id: "root-record".to_string(),
            parent_record_id: Some("parent-record".to_string()),
            parent_agent_id: Some(parent),
            kind: TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let mut task = DialogMessage::user("current task", 3);
        task.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).expect("serialize input anchor"),
        );
        let history = [
            DialogMessage::system("inherited system context", 1),
            DialogMessage::user("inherited user context", 2),
            task,
        ];
        let mut state = CaptureState::new(
            &SessionId::new("session-seed".to_string()),
            &AgentId::new("child-seed".to_string()),
            ChildDisplayGeneration(1),
            Some("task summary".to_string()),
            turn_id,
            None,
            &[],
            false,
            None,
        );

        state.seed_history(&history, &BTreeMap::new());

        assert_eq!(state.baseline.len(), 2);
        assert_eq!(state.baseline[0].role, Role::System);
        assert_eq!(state.baseline[0].content, "inherited system context");
        assert_eq!(state.baseline[1].role, Role::User);
        assert_eq!(state.baseline[1].content, "inherited user context");
        assert!(!state.truncated);
    }

    #[test]
    fn settled_history_projection_is_bounded_and_keeps_newest_messages_in_order() {
        let history: Vec<_> = (0..24)
            .map(|index| {
                DialogMessage::user(format!("{index:02}:{}", "x".repeat(4_096)), index as u64)
            })
            .collect();

        let (messages, truncated) = ChildDisplays::project_history(
            &SessionId::new("session-projection".to_string()),
            &AgentId::new("child-projection".to_string()),
            &history,
            None,
        );

        assert!(truncated);
        assert!(messages.len() < history.len());
        assert!(messages.len() <= MAX_BASELINE_ITEMS);
        assert!(
            messages
                .iter()
                .map(message_size)
                .sum::<usize>()
                <= MAX_BASELINE_BYTES
        );
        let indices: Vec<_> = messages
            .iter()
            .map(|message| {
                message
                    .content
                    .split(':')
                    .next()
                    .expect("message index")
                    .parse::<usize>()
                    .expect("numeric message index")
            })
            .collect();
        assert_eq!(indices.last(), Some(&23));
        assert!(indices.windows(2).all(|pair| pair[1] == pair[0] + 1));
    }

    #[test]
    fn repeated_stream_reconciliation_charges_replaced_bytes_once() {
        let mut state = CaptureState::new(
            &SessionId::new("session-accounting".to_string()),
            &AgentId::new("child-accounting".to_string()),
            ChildDisplayGeneration(1),
            None,
            TurnId::new("turn-accounting".to_string()),
            None,
            &[],
            true,
            None,
        );
        let streamed = "p".repeat(4_000);

        for index in 0..64 {
            state.append_partial(false, &streamed);
            let completed = DialogMessage::assistant(
                format!("{index}:{}", "c".repeat(4_000)),
                Vec::new(),
                index,
            );
            state.completed(&completed);
        }

        let retained_bytes = size_of::<CaptureState>()
            .saturating_add(state.turn_id.0.len())
            .saturating_add(
                state
                    .baseline
                    .iter()
                    .map(message_size)
                    .fold(0usize, usize::saturating_add),
            )
            .saturating_add(
                state
                    .live
                    .iter()
                    .map(activity_size)
                    .fold(0usize, usize::saturating_add),
            )
            .saturating_add(
                state
                    .active_tool_calls
                    .iter()
                    .map(|(call_id, capture)| tool_call_capture_size(call_id, capture))
                    .fold(0usize, usize::saturating_add),
            )
            .saturating_add(
                state
                    .completed_tool_calls
                    .iter()
                    .map(|call_id| size_of::<String>().saturating_add(call_id.len()))
                    .fold(0usize, usize::saturating_add),
            );
        assert_eq!(state.retained_bytes, retained_bytes);
        assert!(state.retained_bytes <= MAX_CAPTURE_BYTES);
    }

    #[test]
    fn tool_capture_preserves_interleaved_chunks_and_completion_metadata() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-tool".to_string());
        let displays = ChildDisplays::default();
        let _guard = displays.begin(
            &SessionId::new("session-tool".to_string()),
            child.clone(),
            Some("tool task".to_string()),
            TurnId::new("turn-tool".to_string()),
            None,
            &[],
            true,
            None,
        );
        _guard.attach(&turn_scope);
        let session_id = SessionId::new("session-tool".to_string());
        let turn_id = TurnId::new("turn-tool".to_string());
        let call = ToolCallRequest {
            id: "call-a".to_string(),
            name: "shell".to_string(),
            arguments: Default::default(),
        };
        let started = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: call.clone(),
        };
        let chunks = [
            ToolOutputChunkEvent {
                session_id: session_id.clone(),
                agent_id: child.clone(),
                turn_id: turn_id.clone(),
                call_id: call.id.clone(),
                stream: "stdout".to_string(),
                chunk: "out-1".to_string(),
            },
            ToolOutputChunkEvent {
                session_id: session_id.clone(),
                agent_id: child.clone(),
                turn_id: turn_id.clone(),
                call_id: call.id.clone(),
                stream: "stderr".to_string(),
                chunk: "err".to_string(),
            },
            ToolOutputChunkEvent {
                session_id: session_id.clone(),
                agent_id: child.clone(),
                turn_id: turn_id.clone(),
                call_id: call.id.clone(),
                stream: "stdout".to_string(),
                chunk: "-2".to_string(),
            },
        ];
        let completed = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            &call.id,
            &call.name,
            "out-1-2err",
            true,
            true,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: None,
            },
        );
        for chunk in &chunks {
            record(
                &turn_scope,
                ChildDisplayEvent::ToolChunk {
                    event: chunk,
                    presentation: None,
                },
            );
        }
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed,
                presentation: None,
            },
        );

        let display = displays.snapshot(&child);
        assert!(display.truncated);
        assert!(matches!(display.live.as_slice(), [
            SubagentActivity::ToolStarted { name: started_name, .. },
            SubagentActivity::ToolChunk { stream: stream1, text: text1, .. },
            SubagentActivity::ToolChunk { stream: stream2, text: text2, .. },
            SubagentActivity::ToolChunk { stream: stream3, text: text3, .. },
            SubagentActivity::ToolCompleted {
                name,
                content,
                is_error: true,
                truncated: true,
                ..
            }
        ] if started_name == "shell"
            && stream1 == "stdout" && text1 == "out-1"
            && stream2 == "stderr" && text2 == "err"
            && stream3 == "stdout" && text3 == "-2"
            && name == "shell" && content.is_empty()));
    }

    #[test]
    fn prestart_and_delegated_completion_diagnostics_are_safe() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-diagnostics".to_string());
        let displays = ChildDisplays::default();
        let _guard = displays.begin(
            &SessionId::new("session-diagnostics".to_string()),
            child.clone(),
            Some("diagnostic task".to_string()),
            TurnId::new("turn-diagnostics".to_string()),
            None,
            &[],
            true,
            None,
        );
        _guard.attach(&turn_scope);
        let session_id = SessionId::new("session-diagnostics".to_string());
        let turn_id = TurnId::new("turn-diagnostics".to_string());
        let rejected = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "rejected-call",
            "shell",
            "invalid arguments",
            true,
            false,
            ToolFeedback::Standard,
        );
        let delegated = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            "delegated-call",
            "subagent",
            "private delegated failure sentinel",
            true,
            false,
            ToolFeedback::Delegated,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::Error("private hook failure sentinel"),
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &rejected,
                presentation: None,
            },
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &delegated,
                presentation: None,
            },
        );
        record(&turn_scope, ChildDisplayEvent::Error("Subagent failed"));

        let display = displays.snapshot(&child);
        assert_eq!(display.live.len(), 3);
        assert!(matches!(
            &display.live[0],
            SubagentActivity::ToolCompleted {
                name,
                content,
                is_error: true,
                ..
            } if name == "shell" && content == "invalid arguments"
        ));
        assert!(matches!(
            &display.live[1],
            SubagentActivity::ToolCompleted {
                name,
                content,
                delegated: true,
                ..
            } if name == "subagent" && content.is_empty()
        ));
        assert!(matches!(
            &display.live[2],
            SubagentActivity::Error(message) if message == "Subagent failed"
        ));
        let rendered = format!("{:?}", display.live);
        assert!(!rendered.contains("private hook failure sentinel"));
        assert!(!rendered.contains("private delegated failure sentinel"));
    }

    #[test]
    fn live_reference_capture_suppresses_bridge_content_and_keeps_typed_child_reference() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-reference".to_string());
        let nested = AgentId::new("nested-child-b".to_string());
        let session_id = SessionId::new("session-reference".to_string());
        let turn_id = TurnId::new("turn-reference".to_string());
        let call = ToolCallRequest {
            id: "launch-call".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let displays = ChildDisplays::default();
        let _guard = displays.begin(
            &session_id,
            child.clone(),
            Some("reference task".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        _guard.attach(&turn_scope);
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-reference".to_string(),
            None,
            false,
            &call,
        ));
        let handle = owner.handle();
        handle.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Launch child".to_string()),
            target: None,
            summary: Some("child subagent execution".to_string()),
        });
        let mut started_snapshot = handle.snapshot();
        assert_eq!(started_snapshot.mode, ToolPresentationMode::Reference);
        started_snapshot.content = Some("started bridge body sentinel".to_string());
        started_snapshot.preview = Some(ToolPreview {
            title: "Answer".to_string(),
            message: "running child preview".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Answer,
        });
        let started = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: call.clone(),
        };
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: Some(&started_snapshot),
            },
        );
        let running = displays.snapshot(&child);
        assert!(matches!(
            &running.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.content.is_none()
                && presentation.references.is_empty()
                && presentation
                    .preview
                    .as_ref()
                    .is_some_and(|preview| preview.message == "running child preview")
        ));
        let chunk = ToolOutputChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call_id: call.id.clone(),
            stream: "stdout".to_string(),
            chunk: "chunk bridge body sentinel".to_string(),
        };
        record(
            &turn_scope,
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: None,
            },
        );
        handle.add_child(nested.clone());
        let mut completed_snapshot = handle.snapshot();
        completed_snapshot.content = Some("completed bridge body sentinel".to_string());
        let completed = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            &call.id,
            &call.name,
            "child agent id: nested-child-b\nsubagent status: completed\nB answer sentinel",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed,
                presentation: Some(&completed_snapshot),
            },
        );

        let provisional = displays.snapshot(&child);
        assert!(matches!(
            &provisional.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.status == ToolPresentationStatus::Running
                && presentation.content.is_none()
                && presentation
                    .preview
                    .as_ref()
                    .is_some_and(|preview| preview.message == "running child preview")
        ));
        assert!(matches!(
            &provisional.live[1],
            SubagentActivity::ToolCompleted {
                content,
                presentation,
                ..
            } if content.is_empty()
                && presentation.as_ref().is_some_and(|presentation| {
                    presentation.mode == ToolPresentationMode::Reference
                        && presentation.status == ToolPresentationStatus::Running
                        && presentation.preview.is_none()
                        && presentation.result_segments.is_empty()
                        && presentation.content.is_none()
                })
        ));
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&completed.result))
            .expect("reference presentation seals");
        apply_settled_presentation(&turn_scope, &sealed);

        let display = displays.snapshot(&child);
        assert_eq!(display.live.len(), 2);
        assert!(matches!(
            &display.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.status == ToolPresentationStatus::Succeeded
                && presentation.content.is_none()
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && presentation.references
                    == vec![ToolReference::Subagent {
                        child_agent_id: nested.clone()
                    }]
        ));
        let (content, presentation) = match &display.live[1] {
            SubagentActivity::ToolCompleted {
                content,
                presentation,
                duration_ms,
                ..
            } => {
                assert_eq!(*duration_ms, 7);
                let presentation = presentation
                    .as_ref()
                    .expect("completed tool keeps its typed presentation");
                assert_eq!(presentation.mode, ToolPresentationMode::Reference);
                assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
                assert_eq!(presentation.content, None);
                assert_eq!(presentation.summary, "child subagent execution");
                assert_eq!(
                    presentation.references,
                    vec![ToolReference::Subagent {
                        child_agent_id: nested
                    }]
                );
                (content, presentation)
            }
            other => panic!("expected reference tool completion, got {other:?}"),
        };
        assert!(content.is_empty());
        assert_eq!(presentation.content, None);
        let rendered = format!("{:?}", display.live);
        let encoded = serde_json::to_string(&display.live).expect("serialize live activities");
        for sentinel in [
            "started bridge body sentinel",
            "chunk bridge body sentinel",
            "completed bridge body sentinel",
            "B answer sentinel",
            "running child preview",
        ] {
            assert!(!rendered.contains(sentinel), "debug leaked {sentinel}");
            assert!(!encoded.contains(sentinel), "json leaked {sentinel}");
        }
    }

    #[test]
    fn failed_reference_capture_preserves_diagnostic_and_typed_links() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-failed-reference".to_string());
        let nested = AgentId::new("nested-failed-child".to_string());
        let session_id = SessionId::new("session-failed-reference".to_string());
        let turn_id = TurnId::new("turn-failed-reference".to_string());
        let call = ToolCallRequest {
            id: "launch-failed".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let displays = ChildDisplays::default();
        let _guard = displays.begin(
            &session_id,
            child.clone(),
            Some("failed reference task".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        _guard.attach(&turn_scope);
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-failed-reference".to_string(),
            None,
            false,
            &call,
        ));
        let handle = owner.handle();
        handle.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Launch child".to_string()),
            target: None,
            summary: Some("child subagent execution".to_string()),
        });
        handle.add_child(nested.clone());
        let completed_snapshot = handle.snapshot();
        let error_output = "error sentinel detail\nchild agent id: nested-failed-child\nsubagent status: failed";
        let completed = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id,
            &call.id,
            &call.name,
            error_output,
            true,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &ToolCallStartedEvent {
                    session_id: SessionId::new("session-failed-reference".to_string()),
                    agent_id: child.clone(),
                    turn_id: TurnId::new("turn-failed-reference".to_string()),
                    call: call.clone(),
                },
                presentation: Some(&completed_snapshot),
            },
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed,
                presentation: Some(&completed_snapshot),
            },
        );
        let sealed = owner
            .finish(ToolPresentationStatus::Failed, Some(&completed.result))
            .expect("failed reference presentation seals");
        assert!(sealed.content.is_none());
        assert_ne!(sealed.summary, "failed");
        assert!(sealed.summary.contains("error sentinel"));
        apply_settled_presentation(&turn_scope, &sealed);

        let display = displays.snapshot(&child);
        assert_eq!(display.live.len(), 2);
        for activity in &display.live {
            let presentation = match activity {
                SubagentActivity::ToolStarted {
                    presentation: Some(presentation),
                    ..
                }
                | SubagentActivity::ToolCompleted {
                    presentation: Some(presentation),
                    ..
                } => presentation,
                other => panic!("expected reference activity, got {other:?}"),
            };
            assert_eq!(presentation.mode, ToolPresentationMode::Reference);
            assert_eq!(presentation.status, ToolPresentationStatus::Failed);
            assert_eq!(presentation.summary, sealed.summary);
            assert!(presentation.content.is_none());
            assert_eq!(
                presentation.references,
                vec![ToolReference::Subagent {
                    child_agent_id: nested.clone()
                }]
            );
        }
        assert!(matches!(
            &display.live[1],
            SubagentActivity::ToolCompleted { content, .. } if content == error_output
        ));

        let mut message = DialogMessage::tool_result(&completed.result, 1);
        sealed.write_metadata(&mut message);
        let (projected, truncated) = ChildDisplays::project_history(
            &session_id,
            &AgentId::new("child-reference".to_string()),
            &[message],
            None,
        );
        assert!(!truncated);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].content, error_output);
        let presentation = projected[0]
            .presentation
            .as_ref()
            .expect("failed reference keeps presentation");
        assert_eq!(presentation.status, ToolPresentationStatus::Failed);
        assert_eq!(presentation.summary, sealed.summary);
        assert_eq!(presentation.content.as_deref(), Some(error_output));
        assert_eq!(
            presentation.references,
            vec![ToolReference::Subagent {
                child_agent_id: nested
            }]
        );
    }

    #[test]
    fn settled_reference_projection_sanitizes_bridge_body_and_preserves_child_reference() {
        let child = AgentId::new("child-settled".to_string());
        let nested = AgentId::new("nested-child-settled".to_string());
        let session_id = SessionId::new("session-settled".to_string());
        let turn_id = TurnId::new("turn-settled".to_string());
        let call = ToolCallRequest {
            id: "launch-settled".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id,
            "exec-settled".to_string(),
            None,
            false,
            &call,
        ));
        owner.handle().configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Launch child".to_string()),
            target: None,
            summary: Some("child subagent execution".to_string()),
        });
        owner.handle().add_child(nested.clone());
        let result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: "child agent id: nested-child-settled\nsubagent status: completed\nB answer sentinel"
            .to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("reference presentation seals");
        let mut message = DialogMessage::tool_result(&result, 1);
        sealed.write_metadata(&mut message);
        assert!(message.content.contains("B answer sentinel"));

        let (projected, truncated) = ChildDisplays::project_history(
            &session_id,
            &child,
            &[message],
            None,
        );
        assert!(!truncated);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].role, Role::Tool);
        assert!(projected[0].content.is_empty());
        let presentation = projected[0]
            .presentation
            .as_ref()
            .expect("settled tool keeps its typed presentation");
        assert_eq!(presentation.mode, ToolPresentationMode::Reference);
        assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
        assert_eq!(presentation.content, None);
        assert_eq!(
            presentation.references,
            vec![ToolReference::Subagent {
                child_agent_id: nested
            }]
        );
        let rendered = format!("{:?}", projected);
        let encoded = serde_json::to_string(&projected).expect("serialize settled projection");
        assert!(!rendered.contains("B answer sentinel"));
        assert!(!encoded.contains("B answer sentinel"));
    }

    fn preview_handle(
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        execution_id: &str,
        call: &ToolCallRequest,
    ) -> ToolPresentationHandle {
        ToolPresentationOwner::new(ToolPresentation::running(
            session_id,
            agent_id,
            turn_id,
            execution_id.to_string(),
            None,
            false,
            call,
        ))
        .handle()
    }

    #[test]
    fn bound_handle_receives_latest_single_row_previews_without_capture_lock_callback() {
        let root = Scope::new_root(ConfigDocument::new());
        let child_scope = root.fork();
        let child = AgentId::new("child-preview".to_string());
        let owner = AgentId::new("owner-preview".to_string());
        let owner_turn = TurnId::new("owner-turn".to_string());
        let turn_id = TurnId::new("child-turn".to_string());
        let session_id = SessionId::new("session-preview".to_string());
        let displays = Arc::new(ChildDisplays::default());
        let guard = displays.begin(
            &session_id,
            child.clone(),
            None,
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        guard.attach(&child_scope);
        let call = ToolCallRequest {
            id: "exec-preview-call".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let handle = preview_handle(
            session_id.clone(),
            owner,
            owner_turn,
            "exec-preview",
            &call,
        );
        let callback_displays = Arc::downgrade(&displays);
        let callback_child = child.clone();
        handle.set_preview_notifier(Some(Arc::new(move || {
            if let Some(displays) = callback_displays.upgrade() {
                let snapshot = displays.snapshot(&callback_child);
                let _ = snapshot.running;
            }
        })));
        guard.bind_preview(handle.clone());
        assert_eq!(handle.snapshot().preview, None);

        record(&child_scope, ChildDisplayEvent::Thinking("  plan\n\tstep  "));
        let preview = handle.snapshot().preview.expect("thinking preview");
        assert_eq!(preview.title, "Thinking");
        assert_eq!(preview.message, "plan step");
        assert_eq!(preview.max_lines, 1);
        assert_eq!(preview.kind, ToolPreviewKind::Thinking);
        assert_ne!(preview.title, preview.message);
        let thinking_revision = handle.snapshot().revision;

        record(&child_scope, ChildDisplayEvent::Answer("alpha "));
        record(&child_scope, ChildDisplayEvent::Answer(" beta"));
        assert_eq!(
            handle.snapshot().preview,
            Some(ToolPreview {
                title: "Answer".to_string(),
                message: "alpha beta".to_string(),
                max_lines: 1,
                kind: ToolPreviewKind::Answer,
            })
        );
        assert!(handle.snapshot().revision > thinking_revision);
        let completed = DialogMessage::assistant("alpha beta", Vec::new(), 1);
        record(&child_scope, ChildDisplayEvent::Completed(&completed));
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("alpha beta")
        );
        let unchanged_revision = handle.snapshot().revision;
        record(&child_scope, ChildDisplayEvent::Completed(&completed));
        assert_eq!(
            handle.snapshot().revision,
            unchanged_revision,
            "unchanged preview suppresses a revision bump"
        );

        let long = format!("{}\u{00e9}", "x".repeat(600));
        record(&child_scope, ChildDisplayEvent::Answer(&long));
        let preview = handle.snapshot().preview.expect("latest answer");
        assert_eq!(preview.title, "Answer");
        assert_eq!(preview.kind, ToolPreviewKind::Answer);
        assert_eq!(preview.message.chars().count(), MAX_PREVIEW_TEXT_TAIL_CHARS);
        assert!(preview.message.ends_with('\u{00e9}'));

        let started = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: ToolCallRequest {
                id: "call-a".to_string(),
                name: format!("  read\nfile{}", "z".repeat(80)),
                arguments: Default::default(),
            },
        };
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: None,
            },
        );
        let preview = handle.snapshot().preview.expect("latest tool");
        assert_eq!(preview.title, "Tool");
        assert_eq!(preview.kind, ToolPreviewKind::Tool);
        assert_ne!(preview.title, preview.message);
        assert_eq!(preview.max_lines, 1);
        assert_eq!(preview.message.chars().count(), MAX_PREVIEW_TOOL_NAME_CHARS);
        assert!(preview.message.starts_with("read file"));

        let chunk = ToolOutputChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call_id: "call-a".to_string(),
            stream: "stdout".to_string(),
            chunk: "output sentinel".to_string(),
        };
        record(
            &child_scope,
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: None,
            },
        );
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: None,
            },
        );
        let started_b = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: ToolCallRequest {
                id: "call-b".to_string(),
                name: "shell".to_string(),
                arguments: Default::default(),
            },
        };
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_b,
                presentation: None,
            },
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| (preview.title.as_str(), preview.message.as_str())),
            Some(("Tool", "shell"))
        );
        // A duplicate start and chunk of an older call must not steal the latest activity.
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: None,
            },
        );
        record(
            &child_scope,
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: None,
            },
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("shell")
        );
        let completed_a = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "call-a",
            &started.call.name,
            "output sentinel",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &child_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed_a,
                presentation: None,
            },
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("shell")
        );
        let rejected = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            "call-rejected",
            "  reject\tme ",
            "not allowed",
            true,
            false,
            ToolFeedback::Standard,
        );
        record(
            &child_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &rejected,
                presentation: None,
            },
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| (preview.title.as_str(), preview.message.as_str())),
            Some(("Tool", "reject me"))
        );
        let started_new = ToolCallStartedEvent {
            session_id: SessionId::new("session-preview".to_string()),
            agent_id: child.clone(),
            turn_id: TurnId::new("child-turn".to_string()),
            call: ToolCallRequest {
                id: "call-new".to_string(),
                name: "newer".to_string(),
                arguments: Default::default(),
            },
        };
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_new,
                presentation: None,
            },
        );
        // A duplicate completion of the rejected call must not roll back the newer preview.
        record(
            &child_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &rejected,
                presentation: None,
            },
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("newer")
        );
        let empty_completed = DialogMessage::assistant("", Vec::new(), 2);
        record(
            &child_scope,
            ChildDisplayEvent::Completed(&empty_completed),
        );
        assert_eq!(
            handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("newer")
        );
        guard.retire_preview();
        assert_eq!(handle.snapshot().preview, None);
        record(&child_scope, ChildDisplayEvent::Answer("after retire"));
        assert_eq!(handle.snapshot().preview, None);
        assert!(displays.snapshot(&child).running);
    }

    #[test]
    fn preview_binding_retires_on_replacement_drop_without_clearing_foreign_calls() {
        let root = Scope::new_root(ConfigDocument::new());
        let first_scope = root.fork();
        let second_scope = root.fork();
        let other_scope = root.fork();
        let child = AgentId::new("child-binding".to_string());
        let other = AgentId::new("other-binding".to_string());
        let owner = AgentId::new("owner-binding".to_string());
        let turn_id = TurnId::new("owner-turn".to_string());
        let session_id = SessionId::new("session-binding".to_string());
        let call = ToolCallRequest {
            id: "launch-call".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let displays = ChildDisplays::default();

        let first_handle = preview_handle(
            session_id.clone(),
            owner.clone(),
            turn_id.clone(),
            "exec-first",
            &call,
        );
        let first = displays.begin(
            &session_id,
            child.clone(),
            None,
            TurnId::new("first-turn".to_string()),
            None,
            &[],
            true,
            None,
        );
        first.attach(&first_scope);
        first.bind_preview(first_handle.clone());
        record(&first_scope, ChildDisplayEvent::Answer("first"));
        assert_eq!(
            first_handle.snapshot().preview,
            Some(ToolPreview {
                title: "Answer".to_string(),
                message: "first".to_string(),
                max_lines: 1,
                kind: ToolPreviewKind::Answer,
            })
        );

        // Replacing the generation retires the old preview and binds only the new handle.
        let second_handle = preview_handle(
            session_id.clone(),
            owner.clone(),
            turn_id.clone(),
            "exec-second",
            &call,
        );
        let second = displays.begin(
            &session_id,
            child.clone(),
            None,
            TurnId::new("second-turn".to_string()),
            None,
            &[],
            true,
            None,
        );
        second.attach(&second_scope);
        assert_eq!(first_handle.snapshot().preview, None);
        second.bind_preview(second_handle.clone());
        record(&second_scope, ChildDisplayEvent::Answer("second"));
        assert_eq!(
            second_handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("second")
        );

        // Dropping the stale guard and recording stale events must neither clear the fresh
        // binding nor expose stale activity.
        drop(first);
        record(&first_scope, ChildDisplayEvent::Answer("stale"));
        assert_eq!(
            second_handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("second")
        );
        assert!(displays.snapshot(&child).running);

        let other_handle = preview_handle(
            session_id.clone(),
            owner,
            turn_id,
            "exec-other",
            &call,
        );
        let other_guard = displays.begin(
            &session_id,
            other.clone(),
            None,
            TurnId::new("other-turn".to_string()),
            None,
            &[],
            true,
            None,
        );
        other_guard.attach(&other_scope);
        other_guard.bind_preview(other_handle.clone());
        record(&other_scope, ChildDisplayEvent::Answer("other"));
        assert_eq!(
            other_handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("other")
        );

        // Dropping one child clears only its own bound handle, never a foreign invocation.
        drop(second);
        assert_eq!(second_handle.snapshot().preview, None);
        assert_eq!(
            other_handle
                .snapshot()
                .preview
                .as_ref()
                .map(|preview| preview.message.as_str()),
            Some("other")
        );
        drop(other_guard);
        assert_eq!(other_handle.snapshot().preview, None);

        // A stale guard cannot bind after its generation was replaced.
        let replaced = displays.begin(
            &SessionId::new("session-binding".to_string()),
            child.clone(),
            None,
            TurnId::new("replaced-turn".to_string()),
            None,
            &[],
            true,
            None,
        );
        let live = displays.begin(
            &SessionId::new("session-binding".to_string()),
            child.clone(),
            None,
            TurnId::new("live-turn".to_string()),
            None,
            &[],
            true,
            None,
        );
        let stale_handle = preview_handle(
            SessionId::new("session-binding".to_string()),
            AgentId::new("owner-binding".to_string()),
            TurnId::new("owner-turn".to_string()),
            "exec-stale",
            &ToolCallRequest {
                id: "launch-call".to_string(),
                name: "spawn_subagent".to_string(),
                arguments: Default::default(),
            },
        );
        replaced.bind_preview(stale_handle.clone());
        record(&first_scope, ChildDisplayEvent::Answer("still stale"));
        assert_eq!(stale_handle.snapshot().preview, None);
        drop(replaced);
        assert_eq!(stale_handle.snapshot().preview, None);
        drop(live);
    }

    #[test]
    fn live_completed_and_reference_presentations_keep_or_suppress_display_fields() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-live-fields".to_string());
        let session_id = SessionId::new("session-live-fields".to_string());
        let turn_id = TurnId::new("turn-live-fields".to_string());
        let displays = ChildDisplays::default();
        let guard = displays.begin(
            &session_id,
            child.clone(),
            Some("live fields".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        guard.attach(&turn_scope);
        let call = ToolCallRequest {
            id: "call-live".to_string(),
            name: "render".to_string(),
            arguments: Default::default(),
        };
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-live".to_string(),
            None,
            false,
            &call,
        ));
        let handle = owner.handle();
        let started = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: call.clone(),
        };
        let mut started_snapshot = handle.snapshot();
        started_snapshot.revision = 5;
        started_snapshot.preview = Some(ToolPreview {
            title: "Tool".to_string(),
            message: "starting".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        });
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: Some(&started_snapshot),
            },
        );
        let chunk = ToolOutputChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call_id: call.id.clone(),
            stream: "stdout".to_string(),
            chunk: "chunk".to_string(),
        };
        let mut chunk_snapshot = handle.snapshot();
        chunk_snapshot.revision = 7;
        chunk_snapshot.preview = Some(ToolPreview {
            title: "Tool".to_string(),
            message: "chunk tail".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        });
        record(
            &turn_scope,
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: Some(&chunk_snapshot),
            },
        );
        let mut completed_snapshot = handle.snapshot();
        completed_snapshot.preview = None;
        completed_snapshot.result_segments = Vec::new();
        let completed = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            &call.id,
            &call.name,
            "body",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed,
                presentation: Some(&completed_snapshot),
            },
        );

        let ref_call = ToolCallRequest {
            id: "call-ref-live".to_string(),
            name: "spawn_subagent".to_string(),
            arguments: Default::default(),
        };
        let ref_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-ref-live".to_string(),
            None,
            false,
            &ref_call,
        ));
        ref_owner.handle().configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Child".to_string()),
            target: None,
            summary: Some("running".to_string()),
        });
        let mut ref_completed = ref_owner.handle().snapshot();
        ref_completed.status = ToolPresentationStatus::Succeeded;
        ref_completed.revision = ref_completed.revision.saturating_add(1);
        ref_completed.preview = Some(ToolPreview {
            title: "Tool".to_string(),
            message: "reference preview".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        });
        ref_completed.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**bridge markdown sentinel**".to_string(),
            max_lines: None,
        }];
        let ref_completed_event = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            &ref_call.id,
            &ref_call.name,
            "bridge body sentinel",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &ref_completed_event,
                presentation: Some(&ref_completed),
            },
        );

        let provisional = displays.snapshot(&child);
        assert!(matches!(
            &provisional.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == started_snapshot.revision
                && presentation
                    .preview
                    .as_ref()
                    .is_some_and(|preview| preview.message == "starting")
        ));
        assert!(matches!(
            &provisional.live[1],
            SubagentActivity::ToolChunk {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == chunk_snapshot.revision
                && presentation
                    .preview
                    .as_ref()
                    .is_some_and(|preview| preview.message == "chunk tail")
        ));
        assert!(matches!(
            &provisional.live[2],
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == completed_snapshot.revision
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
        ));
        assert!(matches!(
            &provisional.live[3],
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                content,
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.status == ToolPresentationStatus::Running
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && content.is_empty()
        ));

        let mut sealed = owner.handle().snapshot();
        sealed.status = ToolPresentationStatus::Succeeded;
        sealed.revision = 8;
        sealed.preview = None;
        sealed.result_segments = Vec::new();
        apply_settled_presentation(&turn_scope, &sealed);

        let display = displays.snapshot(&child);
        assert!(matches!(
            &display.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Succeeded
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && presentation.revision == 8
        ));
        assert!(matches!(
            &display.live[1],
            SubagentActivity::ToolChunk {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Succeeded
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && presentation.revision == 8
        ));
        assert!(matches!(
            &display.live[2],
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Succeeded
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && presentation.revision == 8
        ));
        assert!(matches!(
            &display.live[3],
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                content,
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.status == ToolPresentationStatus::Running
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && content.is_empty()
        ));
        let encoded = serde_json::to_string(&display.live).expect("serialize live activities");
        assert!(!encoded.contains("bridge markdown sentinel"));
        assert!(!encoded.contains("bridge body sentinel"));
        assert!(!encoded.contains("starting"));
        assert!(!encoded.contains("chunk tail"));
    }

    #[test]
    fn settled_presentation_hook_updates_retained_invocation_rows() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-sealed-hook".to_string());
        let session_id = SessionId::new("session-sealed-hook".to_string());
        let turn_id = TurnId::new("turn-sealed-hook".to_string());
        let displays = ChildDisplays::default();
        let guard = displays.begin(
            &session_id,
            child.clone(),
            Some("sealed hook".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        guard.attach(&turn_scope);
        let call = ToolCallRequest {
            id: "call-sealed".to_string(),
            name: "shell".to_string(),
            arguments: Default::default(),
        };
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-sealed".to_string(),
            None,
            false,
            &call,
        ));
        let started_snapshot = owner.handle().snapshot();
        let started = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: call.clone(),
        };
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: Some(&started_snapshot),
            },
        );
        let chunk = ToolOutputChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call_id: call.id.clone(),
            stream: "stdout".to_string(),
            chunk: "chunk body".to_string(),
        };
        let mut chunk_snapshot = owner.handle().snapshot();
        chunk_snapshot.revision = started_snapshot.revision.saturating_add(1);
        record(
            &turn_scope,
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: Some(&chunk_snapshot),
            },
        );
        let completed_event = tool_completed(
            session_id,
            child.clone(),
            turn_id,
            &call.id,
            &call.name,
            "body",
            false,
            false,
            ToolFeedback::Standard,
        );
        let mut completed_snapshot = owner.handle().snapshot();
        completed_snapshot.status = ToolPresentationStatus::Succeeded;
        completed_snapshot.revision = chunk_snapshot.revision.saturating_add(1);
        completed_snapshot.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "early result".to_string(),
            max_lines: std::num::NonZeroU16::new(8),
        }];
        completed_snapshot.result_header_suffix = Some("early suffix".to_string());
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &completed_event,
                presentation: Some(&completed_snapshot),
            },
        );

        let provisional = displays.snapshot(&child);
        assert!(matches!(
            &provisional.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == started_snapshot.revision
        ));
        assert!(matches!(
            &provisional.live[1],
            SubagentActivity::ToolChunk {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == chunk_snapshot.revision
        ));
        assert!(matches!(
            &provisional.live[2],
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Running
                && presentation.revision == completed_snapshot.revision
                && presentation.preview.is_none()
                && presentation.result_segments.is_empty()
                && presentation.result_header_suffix.is_none()
        ));

        let mut sealed = owner.handle().snapshot();
        sealed.status = ToolPresentationStatus::Succeeded;
        // Deliberately no newer revision than the provisional terminal snapshot: the sealed
        // result must still supersede it rather than being blocked as stale.
        sealed.revision = completed_snapshot.revision;
        sealed.duration_ms = Some(42);
        sealed.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**sealed result**".to_string(),
            max_lines: std::num::NonZeroU16::new(8),
        }];
        sealed.result_header_suffix = Some("sealed suffix".to_string());
        sealed.hook_rewritten = true;
        sealed.preview = Some(ToolPreview {
            title: "Tool".to_string(),
            message: "stale sealed preview".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        });
        apply_settled_presentation(&turn_scope, &sealed);

        let display = displays.snapshot(&child);
        assert_eq!(display.live.len(), 3);
        for index in 0..3 {
            let presentation = match &display.live[index] {
                SubagentActivity::ToolStarted {
                    presentation: Some(presentation),
                    ..
                }
                | SubagentActivity::ToolChunk {
                    presentation: Some(presentation),
                    ..
                }
                | SubagentActivity::ToolCompleted {
                    presentation: Some(presentation),
                    ..
                } => presentation,
                other => panic!("expected retained tool row, got {other:?}"),
            };
            assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
            assert_eq!(presentation.revision, sealed.revision);
            assert_eq!(presentation.duration_ms, Some(42));
            assert_eq!(
                presentation.result_segments.first().map(|segment| segment.text.as_str()),
                Some("**sealed result**")
            );
            assert_eq!(
                presentation.result_segments[0].max_lines,
                std::num::NonZeroU16::new(8)
            );
            assert_eq!(
                presentation.result_header_suffix.as_deref(),
                Some("sealed suffix")
            );
            assert!(presentation.hook_rewritten);
            assert!(presentation.preview.is_none());
        }
    }

    #[test]
    fn settled_reconciliation_requires_exact_identity_and_keeps_repeated_call_ids_distinct() {
        let root = Scope::new_root(ConfigDocument::new());
        let turn_scope = root.fork();
        let child = AgentId::new("child-reconcile".to_string());
        let session_id = SessionId::new("session-reconcile".to_string());
        let turn_id = TurnId::new("turn-reconcile".to_string());
        let call = ToolCallRequest {
            id: "repeated-call".to_string(),
            name: "shell".to_string(),
            arguments: Default::default(),
        };
        let orphan_call = ToolCallRequest {
            id: "orphan-call".to_string(),
            name: "shell".to_string(),
            arguments: Default::default(),
        };
        let displays = ChildDisplays::default();
        let guard = displays.begin(
            &session_id,
            child.clone(),
            Some("reconciliation".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        guard.attach(&turn_scope);

        let first_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-first".to_string(),
            None,
            false,
            &call,
        ));
        let second_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-second".to_string(),
            None,
            false,
            &call,
        ));
        let first_started = first_owner.handle().snapshot();
        let second_started = second_owner.handle().snapshot();

        let started_event = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: call.clone(),
        };
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_event,
                presentation: Some(&first_started),
            },
        );
        let mut forged_completion = first_started.clone();
        forged_completion.status = ToolPresentationStatus::Succeeded;
        forged_completion.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**forged first result**".to_string(),
            max_lines: None,
        }];
        let first_completed_event = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            &call.id,
            &call.name,
            "first output",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &first_completed_event,
                presentation: Some(&forged_completion),
            },
        );

        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_event,
                presentation: Some(&second_started),
            },
        );
        let mut provisional_second = second_started.clone();
        provisional_second.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**forged second result**".to_string(),
            max_lines: None,
        }];
        let second_completed_event = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            &call.id,
            &call.name,
            "second output",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &second_completed_event,
                presentation: Some(&provisional_second),
            },
        );

        let orphan_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-orphan".to_string(),
            None,
            false,
            &orphan_call,
        ));
        let orphan_started = orphan_owner.handle().snapshot();
        let orphan_started_event = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call: orphan_call.clone(),
        };
        record(
            &turn_scope,
            ChildDisplayEvent::ToolStarted {
                event: &orphan_started_event,
                presentation: Some(&orphan_started),
            },
        );
        let orphan_completed_event = tool_completed(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            &orphan_call.id,
            &orphan_call.name,
            "orphan output",
            false,
            false,
            ToolFeedback::Standard,
        );
        record(
            &turn_scope,
            ChildDisplayEvent::ToolCompleted {
                event: &orphan_completed_event,
                presentation: None,
            },
        );

        let rows_for =
            |display: &ChildDisplaySnapshot, execution_id: &str| -> Vec<ToolPresentation> {
                display
                    .live
                    .iter()
                    .filter_map(|activity| match activity {
                        SubagentActivity::ToolStarted {
                            presentation: Some(presentation),
                            ..
                        }
                        | SubagentActivity::ToolChunk {
                            presentation: Some(presentation),
                            ..
                        }
                        | SubagentActivity::ToolCompleted {
                            presentation: Some(presentation),
                            ..
                        } if presentation.execution_id == execution_id => {
                            Some(presentation.clone())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };

        let provisional = displays.snapshot(&child);
        assert_eq!(provisional.live.len(), 6);
        let first_rows = rows_for(&provisional, "exec-first");
        assert_eq!(first_rows.len(), 2);
        for presentation in &first_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Running);
            assert_eq!(presentation.revision, first_started.revision);
            assert!(presentation.preview.is_none());
            assert!(presentation.result_segments.is_empty());
        }
        let second_rows = rows_for(&provisional, "exec-second");
        assert_eq!(second_rows.len(), 2);
        for presentation in &second_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Running);
            assert_eq!(presentation.revision, second_started.revision);
            assert!(presentation.preview.is_none());
            assert!(presentation.result_segments.is_empty());
        }
        assert!(matches!(
            &provisional.live[4],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.execution_id == "exec-orphan"
        ));
        assert!(matches!(
            &provisional.live[5],
            SubagentActivity::ToolCompleted {
                presentation: None,
                ..
            }
        ));

        let mut stale = ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-stale".to_string(),
            None,
            false,
            &call,
        );
        stale.status = ToolPresentationStatus::Succeeded;
        stale.revision = 99;
        stale.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**stale result**".to_string(),
            max_lines: None,
        }];
        apply_settled_presentation(&turn_scope, &stale);
        let after_stale = displays.snapshot(&child);
        assert_eq!(after_stale.live.len(), 6);
        for execution_id in ["exec-first", "exec-second"] {
            for presentation in rows_for(&after_stale, execution_id) {
                assert_eq!(presentation.status, ToolPresentationStatus::Running);
                assert!(presentation.result_segments.is_empty());
            }
        }
        assert!(!format!("{:?}", after_stale.live).contains("stale result"));

        let mut orphan_sealed = orphan_owner.handle().snapshot();
        orphan_sealed.status = ToolPresentationStatus::Succeeded;
        orphan_sealed.revision = 1;
        orphan_sealed.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**orphan result**".to_string(),
            max_lines: None,
        }];
        apply_settled_presentation(&turn_scope, &orphan_sealed);
        let after_orphan = displays.snapshot(&child);
        assert_eq!(after_orphan.live.len(), 6);
        assert!(matches!(
            &after_orphan.live[4],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Succeeded
                && presentation.result_segments.first().map(|segment| segment.text.as_str()) == Some("**orphan result**")
        ));
        assert!(matches!(
            &after_orphan.live[5],
            SubagentActivity::ToolCompleted {
                presentation: None,
                ..
            }
        ));

        let mut first_sealed = first_owner.handle().snapshot();
        first_sealed.status = ToolPresentationStatus::Succeeded;
        first_sealed.revision = 4;
        first_sealed.duration_ms = Some(11);
        first_sealed.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**first result**".to_string(),
            max_lines: None,
        }];
        apply_settled_presentation(&turn_scope, &first_sealed);
        let after_first = displays.snapshot(&child);
        let first_rows = rows_for(&after_first, "exec-first");
        assert_eq!(first_rows.len(), 2);
        for presentation in &first_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
            assert_eq!(presentation.revision, 4);
            assert_eq!(presentation.duration_ms, Some(11));
            assert_eq!(
                presentation.result_segments.first().map(|segment| segment.text.as_str()),
                Some("**first result**")
            );
            assert!(presentation.preview.is_none());
        }
        let second_rows = rows_for(&after_first, "exec-second");
        assert_eq!(second_rows.len(), 2);
        for presentation in &second_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Running);
            assert!(presentation.result_segments.is_empty());
        }

        let mut second_sealed = second_owner.handle().snapshot();
        second_sealed.status = ToolPresentationStatus::Failed;
        second_sealed.revision = 3;
        second_sealed.duration_ms = Some(22);
        second_sealed.result_segments = vec![ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: "**second result**".to_string(),
            max_lines: None,
        }];
        apply_settled_presentation(&turn_scope, &second_sealed);
        let after_second = displays.snapshot(&child);
        let second_rows = rows_for(&after_second, "exec-second");
        assert_eq!(second_rows.len(), 2);
        for presentation in &second_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Failed);
            assert_eq!(presentation.revision, 3);
            assert_eq!(presentation.duration_ms, Some(22));
            assert_eq!(
                presentation.result_segments.first().map(|segment| segment.text.as_str()),
                Some("**second result**")
            );
            assert!(presentation.preview.is_none());
        }
        let first_rows = rows_for(&after_second, "exec-first");
        assert_eq!(first_rows.len(), 2);
        for presentation in &first_rows {
            assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
            assert_eq!(
                presentation.result_segments.first().map(|segment| segment.text.as_str()),
                Some("**first result**")
            );
        }
    }

    #[test]
    fn provider_extra_metadata_is_ignored_for_display_budget_and_projection() {
        let child = AgentId::new("child-provider-extra".to_string());
        let session_id = SessionId::new("session-provider-extra".to_string());
        let turn_id = TurnId::new("turn-provider-extra".to_string());
        let call = ToolCallRequest {
            id: "call-provider-extra".to_string(),
            name: "render".to_string(),
            arguments: Default::default(),
        };
        let result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: "body".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let mut presentation = ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id,
            "exec-provider-extra".to_string(),
            None,
            false,
            &call,
        );
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.revision = 1;
        let mut message = DialogMessage::tool_result(&result, 1);
        presentation.write_metadata(&mut message);
        let display_size_without_extra = dialog_message_size(&message);
        let mut metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .cloned()
            .expect("presentation metadata");
        let metadata_object = metadata.as_object_mut().expect("metadata object");
        metadata_object.insert("display_eligible".to_string(), Value::Bool(true));
        metadata_object.insert("display_id".to_string(), Value::String("render".to_string()));
        metadata_object.insert(
            "provider_extra".to_string(),
            serde_json::json!({"blob": "x".repeat(12 * 1024)}),
        );
        message
            .extra
            .insert(TOOL_PRESENTATION_KEY.to_string(), metadata);
        assert_eq!(dialog_message_size(&message), display_size_without_extra);

        let (projected, truncated) = ChildDisplays::project_history(
            &session_id,
            &child,
            &[message],
            None,
        );
        assert!(!truncated);
        assert_eq!(projected.len(), 1);
        assert_eq!(
            projected[0]
                .presentation
                .as_ref()
                .map(|presentation| presentation.execution_id.as_str()),
            Some("exec-provider-extra")
        );
        let encoded = serde_json::to_string(&projected).expect("serialize projection");
        assert!(!encoded.contains("provider_extra"));
        assert!(!encoded.contains("display_eligible"));
        assert!(!encoded.contains("display_id"));
        assert!(!encoded.contains(&"x".repeat(1024)));
    }

    struct MarkdownTool;

    #[async_trait::async_trait]
    impl rcode_protocol::Tool for MarkdownTool {
        fn definition(&self) -> rcode_protocol::ToolDefinition {
            rcode_protocol::ToolDefinition {
                name: "render".to_string(),
                description: "renders result markdown".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &rcode_protocol::WorkspacePolicy,
            _args: serde_json::Map<String, Value>,
        ) -> rcode_core::CoreResult<String> {
            Ok(String::new())
        }

        fn render_result(
            &self,
            call: &ToolCallRequest,
            result: &ToolCallResult,
            _extra: Option<&serde_json::Map<String, Value>>,
            _hook_rewritten: bool,
        ) -> Option<ToolResultDisplay> {
            (!result.output.is_empty()).then(|| ToolResultDisplay {
                segments: vec![ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: format!("**{}**: {}", call.name, result.output),
                    max_lines: None,
                }],
                header_suffix: None,
                failure_reason: None,
            })
        }
    }

    #[test]
    fn history_results_restore_child_result_markdown_for_settled_and_resumed_baseline() {
        let session_id = SessionId::new("session-markdown".to_string());
        let child = AgentId::new("child-markdown".to_string());
        let turn_id = TurnId::new("turn-markdown".to_string());
        let call = ToolCallRequest {
            id: "call-markdown".to_string(),
            name: "render".to_string(),
            arguments: Default::default(),
        };
        let registry = Arc::new(ToolRegistry::new());
        registry
            .register(Arc::new(MarkdownTool))
            .expect("register markdown tool");
        let assistant = DialogMessage::assistant("calling", vec![call.clone()], 1);
        let result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: "body".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let mut message = DialogMessage::tool_result(&result, 2);
        let mut presentation = ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-markdown".to_string(),
            None,
            false,
            &call,
        );
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.revision = 1;
        presentation.write_metadata(&mut message);
        let history = vec![assistant.clone(), message.clone()];

        let (projected, truncated) = ChildDisplays::project_history(
            &session_id,
            &child,
            &history,
            Some(registry.as_ref()),
        );
        assert!(!truncated);
        assert_eq!(projected.len(), 2);
        let tool = projected
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("projected tool message");
        assert_eq!(
            tool.presentation
                .as_ref()
                .and_then(|presentation| presentation.result_segments.first().map(|segment| segment.text.as_str())),
            Some("**render**: body")
        );

        let (other_session_projected, _) = ChildDisplays::project_history(
            &SessionId::new("session-markdown-other".to_string()),
            &child,
            &history,
            Some(registry.as_ref()),
        );
        let other_session_tool = other_session_projected
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("projected tool message for other session");
        assert_eq!(
            other_session_tool
                .presentation
                .as_ref()
                .and_then(|presentation| presentation.result_segments.first().map(|segment| segment.text.as_str())),
            None
        );

        let repeated_assistant = DialogMessage::assistant("calling again", vec![call.clone()], 3);
        let repeated_result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: "second body".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let mut repeated_message = DialogMessage::tool_result(&repeated_result, 4);
        let mut repeated_presentation = presentation.clone();
        repeated_presentation.execution_id = "exec-markdown-repeat".to_string();
        repeated_presentation.write_metadata(&mut repeated_message);
        let repeated_history = vec![
            assistant.clone(),
            message.clone(),
            repeated_assistant,
            repeated_message,
        ];
        let (repeated_projected, repeated_truncated) = ChildDisplays::project_history(
            &session_id,
            &child,
            &repeated_history,
            Some(registry.as_ref()),
        );
        assert!(!repeated_truncated);
        let repeated_results: Vec<_> = repeated_projected
            .iter()
            .filter(|message| message.role == Role::Tool)
            .filter_map(|message| {
                message
                    .presentation
                    .as_ref()
                    .and_then(|presentation| presentation.result_segments.first().map(|segment| segment.text.as_str()))
            })
            .collect();
        assert_eq!(
            repeated_results,
            vec!["**render**: body", "**render**: second body"]
        );

        let baseline = [
            DialogMessage::system("inherited", 0),
            assistant.clone(),
            message,
        ];
        let state = CaptureState::new(
            &session_id,
            &child,
            ChildDisplayGeneration(1),
            None,
            turn_id,
            None,
            &baseline,
            true,
            Some(registry.as_ref()),
        );
        let tool = state
            .baseline
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("resumed baseline tool message");
        assert_eq!(
            tool.presentation
                .as_ref()
                .and_then(|presentation| presentation.result_segments.first().map(|segment| segment.text.as_str())),
            Some("**render**: body")
        );

        let mut reference_presentation = presentation;
        reference_presentation.mode = ToolPresentationMode::Reference;
        let mut reference_message = DialogMessage::tool_result(&result, 3);
        reference_presentation.write_metadata(&mut reference_message);
        let reference_history = [
            DialogMessage::assistant("calling", vec![call], 1),
            reference_message,
        ];
        let (projected, _) = ChildDisplays::project_history(
            &session_id,
            &child,
            &reference_history,
            Some(registry.as_ref()),
        );
        let tool = projected
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("projected reference tool message");
        assert_eq!(
            tool.presentation
                .as_ref()
                .and_then(|presentation| presentation.result_segments.first().map(|segment| segment.text.as_str())),
            None
        );
    }

    fn child_report_fixture(
        session_id: &SessionId,
        agent_id: &AgentId,
        is_root: bool,
        execution_id: &str,
    ) -> BgTaskReport {
        BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("render-1"),
            description: "live render".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: BgTaskOrigin {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: TurnId::new("turn-report"),
                execution_id: execution_id.to_string(),
                call_id: "call-report".to_string(),
                tool_name: "render".to_string(),
                is_root,
                parent_execution_id: None,
            },
            request: ToolCallRequest {
                id: "call-report".to_string(),
                name: "render".to_string(),
                arguments: Default::default(),
            },
            result: Some(ToolCallResult { call_id: "call-report".to_string(),
            name: "render".to_string(),
            output: "body".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
            provider_extra: None,
            display_eligible: true,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(4),
        }
    }

    fn report_dialog(report: &BgTaskReport) -> DialogMessage {
        let mut message = DialogMessage::system("report body", 5);
        report.write_to_message(&mut message).expect("report extra");
        message
    }

    #[test]
    fn projected_child_reports_attach_markdown_and_exclude_private_metadata() {
        let session_id = SessionId::new("session-child-report".to_string());
        let child = AgentId::new("child-report".to_string());
        let report = child_report_fixture(&session_id, &child, false, "exec-report-child");
        let message = report_dialog(&report);
        let mut assistant_call = report.request.clone();
        assistant_call.arguments.insert(
            BACKGROUND_TASK_ARGUMENT.to_string(),
            serde_json::json!({"description": "live render"}),
        );
        let assistant = DialogMessage::assistant("calling", vec![assistant_call], 1);
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: report.task_id.clone(),
            description: report.description.clone(),
            policy: report.policy,
            origin: report.origin.clone(),
        };
        let mut ack_message = DialogMessage::tool_result(&ack.tool_result(), 2);
        let ack_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            TurnId::new("turn-report"),
            "exec-report-child".to_string(),
            None,
            false,
            &report.request,
        ));
        assert!(ack_owner.mark_backgrounded());
        ack_owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("backgrounded ack seals");
        ack_owner.write_metadata(&mut ack_message);
        ack.write_to_message(&mut ack_message).expect("ack extra");
        let ordered = vec![assistant, ack_message, message.clone()];
        let registry = Arc::new(ToolRegistry::new());
        registry
            .register(Arc::new(MarkdownTool))
            .expect("register markdown tool");

        let (projected, truncated) = ChildDisplays::project_history(
            &session_id,
            &child,
            &ordered,
            Some(registry.as_ref()),
        );
        assert!(!truncated);
        assert_eq!(projected.len(), 3);
        let report_message = projected
            .iter()
            .find(|message| message.role == Role::System)
            .expect("projected report system message");
        let presentation = report_message
            .presentation
            .as_ref()
            .expect("report child presentation");
        assert_eq!(
            presentation.execution_id,
            report.presentation_execution_id()
        );
        assert_eq!(presentation.title, "live render");
        assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
        assert_eq!(presentation.content.as_deref(), Some("body"));
        assert_eq!(
            presentation.result_segments.first().map(|segment| segment.text.as_str()),
            Some("**render**: body")
        );
        let encoded = serde_json::to_string(&projected).expect("serialize child report");
        assert!(!encoded.contains("bgtask_report"));
        assert!(!encoded.contains("provider_extra"));

        let mut stripped = message.clone();
        stripped.extra.remove(BGTASK_REPORT_KEY);
        assert_eq!(
            dialog_message_size(&message),
            dialog_message_size(&stripped)
        );

        let (foreign, _) = ChildDisplays::project_history(
            &session_id,
            &AgentId::new("other-child".to_string()),
            &ordered,
            Some(registry.as_ref()),
        );
        assert_eq!(foreign.len(), 3);
        let foreign_report = foreign
            .iter()
            .find(|message| message.role == Role::System)
            .expect("projected report system message");
        assert!(foreign_report.presentation.is_none());
    }

    #[test]
    fn live_child_report_is_new_activity_and_never_overwrites_background_ack() {
        let session_id = SessionId::new("session-child-live-report".to_string());
        let child = AgentId::new("child-live-report".to_string());
        let turn_id = TurnId::new("turn-live-report".to_string());
        let call = ToolCallRequest {
            id: "call-original".to_string(),
            name: "render".to_string(),
            arguments: Default::default(),
        };
        let root = Scope::new_root(ConfigDocument::new());
        let child_scope = root.fork();
        let displays = ChildDisplays::default();
        let guard = displays.begin(
            &session_id,
            child.clone(),
            Some("child task".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
            None,
        );
        guard.attach(&child_scope);

        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child.clone(),
            turn_id.clone(),
            "exec-original".to_string(),
            None,
            false,
            &call,
        ));
        let started = owner.handle().snapshot();
        let started_event = ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            call,
        };
        record(
            &child_scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_event,
                presentation: Some(&started),
            },
        );
        assert!(owner.mark_backgrounded());
        let result = ToolCallResult { call_id: "call-original".to_string(),
        name: "render".to_string(),
        output: "ack".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("backgrounded ack seals");
        assert_eq!(sealed.status, ToolPresentationStatus::Backgrounded);
        apply_settled_presentation(&child_scope, &sealed);
        let before = displays.snapshot(&child);
        assert_eq!(before.live.len(), 1);
        assert!(matches!(
            &before.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Backgrounded
                && presentation.execution_id == "exec-original"
        ));

        let report = child_report_fixture(&session_id, &child, false, "exec-report-live");
        let report_presentation =
            ToolPresentation::from_bg_task_report(&report, &session_id, &child, None)
                .expect("report presentation");
        assert!(displays.apply_report_presentation(&child, &report_presentation));
        assert!(!displays.apply_report_presentation(&child, &report_presentation));
        apply_settled_presentation(&child_scope, &report_presentation);

        let after = displays.snapshot(&child);
        assert_eq!(after.live.len(), 2);
        assert!(matches!(
            &after.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.status == ToolPresentationStatus::Backgrounded
                && presentation.execution_id == "exec-original"
        ));
        assert!(matches!(
            &after.live[1],
            SubagentActivity::Message(message)
                if message.role == Role::System
                    && message.content.is_empty()
                    && message.presentation.as_ref().is_some_and(|presentation| {
                        presentation.execution_id == report.presentation_execution_id()
                            && presentation.status == ToolPresentationStatus::Succeeded
                    })
        ));
    }

    #[test]
    fn resumed_child_report_inserts_into_current_capture_by_child_and_report_id() {
        let session_id = SessionId::new("session-resumed-report".to_string());
        let child = AgentId::new("child-resumed-report".to_string());
        let root = Scope::new_root(ConfigDocument::new());
        let displays = ChildDisplays::default();
        let old_scope = root.fork();
        let old_guard = displays.begin(
            &session_id,
            child.clone(),
            Some("old".to_string()),
            TurnId::new("turn-old"),
            None,
            &[],
            true,
            None,
        );
        old_guard.attach(&old_scope);
        let new_scope = root.fork();
        let new_guard = displays.begin(
            &session_id,
            child.clone(),
            Some("new".to_string()),
            TurnId::new("turn-new"),
            None,
            &[],
            true,
            None,
        );
        new_guard.attach(&new_scope);

        let report = child_report_fixture(&session_id, &child, false, "exec-previous");
        let presentation =
            ToolPresentation::from_bg_task_report(&report, &session_id, &child, None)
                .expect("report presentation");
        assert_ne!(presentation.turn_id, TurnId::new("turn-new"));
        assert!(!displays.apply_report_presentation(
            &AgentId::new("other-child".to_string()),
            &presentation,
        ));
        assert!(displays.apply_report_presentation(&child, &presentation));
        assert!(!displays.apply_report_presentation(&child, &presentation));

        let snapshot = displays.snapshot(&child);
        assert!(snapshot.running);
        assert_eq!(snapshot.task_summary.as_deref(), Some("new"));
        assert_eq!(snapshot.live.len(), 1);
        assert!(matches!(
            &snapshot.live[0],
            SubagentActivity::Message(message)
                if message.role == Role::System
                    && message.presentation.as_ref().is_some_and(|presented| {
                        presented.execution_id == report.presentation_execution_id()
                    })
        ));

        drop(old_guard);
        let after = displays.snapshot(&child);
        assert!(after.running);
        assert_eq!(after.live.len(), 1);
        drop(new_guard);
    }

    fn hinted_presentation() -> ToolPresentation {
        let session_id = SessionId::new("session-budget".to_string());
        let child = AgentId::new("child-budget".to_string());
        let call = ToolCallRequest {
            id: "call-budget".to_string(),
            name: "render".to_string(),
            arguments: Default::default(),
        };
        let mut presentation = ToolPresentation::running(
            session_id,
            child,
            TurnId::new("turn-budget"),
            "exec-budget".to_string(),
            None,
            false,
            &call,
        );
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.revision = 1;
        presentation.set_result_display(Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "abcdefghij".to_string(),
                max_lines: std::num::NonZeroU16::new(8),
            }],
            header_suffix: Some("suffix".to_string()),
            failure_reason: None,
        }));
        presentation.hook_rewritten = true;
        presentation.target = Some("compact target".to_string());
        presentation
    }

    #[test]
    fn bounded_child_presentation_keeps_suffix_and_clips_markdown_within_budget() {
        let presentation = hinted_presentation();
        let base = tool_presentation_base_size(&presentation);
        let mut without_target = presentation.clone();
        without_target.target = None;
        assert_eq!(
            base,
            tool_presentation_base_size(&without_target)
                .saturating_add("compact target".len())
        );
        assert_eq!(
            tool_presentation_size(&presentation),
            base.saturating_add(10)
        );
        assert!(
            bounded_presentation(&presentation, false, base.saturating_sub(1), None).is_none()
        );

        let (clipped, changed) =
            bounded_presentation(&presentation, false, base.saturating_add(4), None)
                .expect("clipped presentation");
        assert!(changed);
        assert!(clipped.truncated);
        assert_eq!(
            clipped.result_segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "abcd".to_string(),
                max_lines: std::num::NonZeroU16::new(8),
            }]
        );
        assert_eq!(clipped.result_header_suffix.as_deref(), Some("suffix"));
        assert_eq!(clipped.target.as_deref(), Some("compact target"));
        assert!(clipped.hook_rewritten);

        let (suffix_only, changed) = bounded_presentation(&presentation, false, base, None)
            .expect("suffix-only presentation");
        assert!(changed);
        assert!(suffix_only.result_segments.is_empty());
        assert_eq!(suffix_only.result_header_suffix.as_deref(), Some("suffix"));
        assert_eq!(suffix_only.target.as_deref(), Some("compact target"));
        assert!(suffix_only.hook_rewritten);

        let (reference, _) =
            bounded_presentation(&presentation, true, base.saturating_add(64), None)
                .expect("reference presentation");
        assert!(reference.result_segments.is_empty());
        assert_eq!(reference.result_header_suffix, None);
        assert_eq!(reference.target.as_deref(), Some("compact target"));
        assert!(reference.hook_rewritten);
    }

    #[test]
    fn projected_child_markdown_clip_preserves_suffix_and_drops_orphan_hint() {
        let presentation = hinted_presentation();
        let display = presentation;
        let mut message = SubagentMessage {
            role: Role::Tool,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(display),
        };
        let markdown = message
            .presentation
            .as_mut()
            .expect("presentation")
            .result_segments
            .pop()
            .expect("result segment")
            .text;
        let base = message_size(&message);
        message
            .presentation
            .as_mut()
            .expect("presentation")
            .result_segments
            .push(ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: markdown.clone(),
                max_lines: std::num::NonZeroU16::new(8),
            });
        assert!(clip_projected_markdown(
            &mut message,
            base.saturating_add(3)
        ));
        let clipped = message.presentation.as_ref().expect("presentation");
        assert!(clipped.truncated);
        assert_eq!(
            clipped.result_segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "abc".to_string(),
                max_lines: std::num::NonZeroU16::new(8),
            }]
        );
        assert_eq!(clipped.result_header_suffix.as_deref(), Some("suffix"));
        assert_eq!(clipped.target.as_deref(), Some("compact target"));

        let mut suffix_only = SubagentMessage {
            role: Role::Tool,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(hinted_presentation()),
        };
        let base = {
            let presentation = suffix_only.presentation.as_mut().expect("presentation");
            presentation.result_segments.clear();
            message_size(&suffix_only)
        };
        suffix_only
            .presentation
            .as_mut()
            .expect("presentation")
            .result_segments
            .push(ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown,
                text: markdown,
                max_lines: std::num::NonZeroU16::new(8),
            });
        assert!(clip_projected_markdown(&mut suffix_only, base));
        let clipped = suffix_only.presentation.as_ref().expect("presentation");
        assert!(clipped.truncated);
        assert!(clipped.result_segments.is_empty());
        assert_eq!(clipped.result_header_suffix.as_deref(), Some("suffix"));
        assert_eq!(clipped.target.as_deref(), Some("compact target"));
    }

    #[test]
    fn bounded_child_presentation_preserves_segment_boundaries() {
        let mut presentation = hinted_presentation();
        presentation.set_result_display(Some(ToolResultDisplay {
            segments: vec![
                ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: "first".to_string(),
                    max_lines: std::num::NonZeroU16::new(4),
                },
                ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: "second-part".to_string(),
                    max_lines: std::num::NonZeroU16::new(6),
                },
            ],
            header_suffix: None,
            failure_reason: None,
        }));
        let mut bare = presentation.clone();
        bare.result_segments.clear();
        let base = tool_presentation_base_size(&bare);

        let full_budget = base + "first".len() + "second-part".len();
        let (full, changed) = bounded_presentation(&presentation, false, full_budget, None)
            .expect("full multi-segment presentation");
        assert!(!changed);
        assert_eq!(full.result_segments, presentation.result_segments);

        let (clipped, changed) = bounded_presentation(&presentation, false, base + 8, None)
            .expect("clipped multi-segment presentation");
        assert!(changed);
        assert!(clipped.truncated);
        assert_eq!(
            clipped.result_segments.as_slice(),
            &[
                ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: "first".to_string(),
                    max_lines: std::num::NonZeroU16::new(4),
                },
                ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: "sec".to_string(),
                    max_lines: std::num::NonZeroU16::new(6),
                },
            ]
        );
    }

    #[test]
    fn child_clips_preserve_plain_and_markdown_segment_formats() {
        use rcode_protocol::TextFormat;

        let segments = vec![
            ToolResultSegment {
                format: TextFormat::Plain,
                text: "plain-body".to_string(),
                max_lines: std::num::NonZeroU16::new(2),
            },
            ToolResultSegment {
                format: TextFormat::Markdown,
                text: "**bold-body**".to_string(),
                max_lines: None,
            },
        ];
        let mut presentation = hinted_presentation();
        presentation.result_segments = segments.clone();
        presentation.result_header_suffix = None;
        let mut bare = presentation.clone();
        bare.result_segments.clear();
        let base = tool_presentation_base_size(&bare);
        let budget = base + "plain-body".len() + "**bo".len();
        let expected = vec![
            segments[0].clone(),
            ToolResultSegment {
                format: TextFormat::Markdown,
                text: "**bo".to_string(),
                max_lines: None,
            },
        ];

        let (clipped, changed) = bounded_presentation(&presentation, false, budget, None)
            .expect("clipped mixed-format presentation");
        assert!(changed);
        assert_eq!(clipped.result_segments, expected);

        let mut message = SubagentMessage {
            role: Role::Tool,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(presentation),
        };
        message
            .presentation
            .as_mut()
            .expect("presentation")
            .result_segments
            .clear();
        let message_base = message_size(&message);
        message
            .presentation
            .as_mut()
            .expect("presentation")
            .result_segments = segments;
        assert!(clip_projected_markdown(
            &mut message,
            message_base + "plain-body".len() + "**bo".len()
        ));
        let projected = message.presentation.expect("clipped presentation");
        assert!(projected.truncated);
        assert_eq!(projected.result_segments, expected);
    }
}
