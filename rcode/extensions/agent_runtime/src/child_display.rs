use crate::util::lock_or_recover;
use rcode_core::{Scope, StateKey};
use rcode_protocol::{
    keys, ChildDisplayEvent, ChildDisplaySink, DialogMessage, Role, SubagentActivity,
    SubagentMessage, ThinkingDisplay, ToolFeedback, TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId,
    THINKING_DISPLAY_KEY,
};
use serde_json::Value;
use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const MAX_CAPTURE_BYTES: usize = 128 * 1024;
const MAX_CAPTURE_ITEMS: usize = 256;
const MAX_BASELINE_BYTES: usize = MAX_CAPTURE_BYTES / 2;
const MAX_BASELINE_ITEMS: usize = MAX_CAPTURE_ITEMS / 2;
const MAX_ITEM_BYTES: usize = 32 * 1024;
const MAX_TASK_SUMMARY_BYTES: usize = 1024;

#[derive(Debug, Default)]
pub(crate) struct ChildDisplays {
    executions: Arc<Mutex<HashMap<rcode_protocol::AgentId, Arc<ChildDisplayExecution>>>>,
    next_generation: AtomicU64,
}

impl ChildDisplays {
    pub(crate) fn project_history(messages: &[DialogMessage]) -> (Vec<SubagentMessage>, bool) {
        project_history_with_limits(
            messages,
            None,
            MAX_BASELINE_BYTES,
            MAX_BASELINE_ITEMS,
        )
    }
    pub(crate) fn begin(
        &self,
        child: rcode_protocol::AgentId,
        task_summary: Option<String>,
        turn_id: TurnId,
        input_anchor: Option<TurnDisplayAnchor>,
        baseline: &[DialogMessage],
        baseline_seeded: bool,
    ) -> ChildDisplayGuard {
        let generation = ChildDisplayGeneration(
            self.next_generation
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1),
        );
        let execution = Arc::new(ChildDisplayExecution {
            state: Mutex::new(CaptureState::new(
                generation,
                task_summary,
                turn_id,
                input_anchor,
                baseline,
                baseline_seeded,
            )),
        });
        lock_or_recover(&self.executions).insert(child.clone(), Arc::clone(&execution));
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
        let executions = lock_or_recover(&self.executions);
        if executions
            .get(&self.child)
            .is_some_and(|current| Arc::ptr_eq(current, &self.execution))
        {
            lock_or_recover(&self.execution.state).clear_for_idle();
        }
    }
}

#[derive(Debug)]
struct ChildDisplayExecution {
    state: Mutex<CaptureState>,
}

impl ChildDisplayExecution {
    fn seed_history(&self, messages: &[DialogMessage]) {
        lock_or_recover(&self.state).seed_history(messages);
    }
}

impl ChildDisplaySink for ChildDisplayExecution {
    fn record(&self, event: ChildDisplayEvent<'_>) {
        lock_or_recover(&self.state).record(event);
    }
}

const CHILD_DISPLAY_CAPTURE: StateKey<Arc<ChildDisplayExecution>> =
    StateKey::new("agent_runtime.child_display_capture");

pub(crate) fn seed_history(scope: &Scope, messages: &[DialogMessage]) {
    if let Ok(Some(execution)) = scope.get_inherited(&CHILD_DISPLAY_CAPTURE) {
        execution.seed_history(messages);
    }
}


#[derive(Debug, Default, Clone, Copy)]
struct PartialCall {
    thinking: Option<usize>,
    answer: Option<usize>,
}
#[derive(Debug, Clone, Copy)]
struct ToolCallCapture {
    generation: u64,
    streamed: bool,
}

#[derive(Debug)]
struct CaptureState {
    generation: ChildDisplayGeneration,
    running: bool,
    task_summary: Option<String>,
    turn_id: TurnId,
    input_anchor: Option<TurnDisplayAnchor>,
    baseline_seeded: bool,
    baseline: Vec<SubagentMessage>,
    live: Vec<SubagentActivity>,
    live_tool_generations: Vec<Option<u64>>,
    active_tool_calls: HashMap<String, ToolCallCapture>,
    next_tool_generation: u64,
    partial_call: Option<PartialCall>,
    retained_bytes: usize,
    truncated: bool,
}

impl CaptureState {
    fn new(
        generation: ChildDisplayGeneration,
        task_summary: Option<String>,
        turn_id: TurnId,
        input_anchor: Option<TurnDisplayAnchor>,
        baseline: &[DialogMessage],
        baseline_seeded: bool,
    ) -> Self {
        let mut state = Self {
            generation,
            running: true,
            task_summary: None,
            turn_id,
            input_anchor: None,
            baseline_seeded,
            baseline: Vec::new(),
            live: Vec::new(),
            live_tool_generations: Vec::new(),
            active_tool_calls: HashMap::new(),
            next_tool_generation: 1,
            partial_call: None,
            retained_bytes: size_of::<Self>(),
            truncated: false,
        };
        state.retained_bytes = state
            .retained_bytes
            .saturating_add(state.turn_id.0.len());

        if let Some(summary) = task_summary {
            let clipped = prefix(&summary, MAX_TASK_SUMMARY_BYTES);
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
                baseline,
                None,
                byte_limit,
                MAX_BASELINE_ITEMS,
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

    fn seed_history(&mut self, messages: &[DialogMessage]) {
        if !self.running || self.baseline_seeded {
            return;
        }
        let byte_limit =
            MAX_BASELINE_BYTES.min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes));
        let (projected, truncated) = project_history_with_limits(
            messages,
            Some(&self.turn_id),
            byte_limit,
            MAX_BASELINE_ITEMS,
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
        self.task_summary = None;
        self.turn_id = TurnId::new(String::new());
        self.input_anchor = None;
        self.baseline_seeded = true;
        self.baseline = Vec::new();
        self.live = Vec::new();
        self.live_tool_generations = Vec::new();
        self.active_tool_calls = HashMap::new();
        self.next_tool_generation = 1;
        self.partial_call = None;
        self.retained_bytes = size_of::<Self>();
        self.truncated = false;
    }

    fn record(&mut self, event: ChildDisplayEvent<'_>) {
        if !self.running {
            return;
        }
        match event {
            ChildDisplayEvent::Input(text) => self.push_message(Role::User, text, true),
            ChildDisplayEvent::System(text) => self.push_message(Role::System, text, false),
            ChildDisplayEvent::Thinking(text) => self.append_partial(true, text),
            ChildDisplayEvent::Answer(text) => self.append_partial(false, text),
            ChildDisplayEvent::Completed(message) => self.completed(message),
            ChildDisplayEvent::Error(message) => self.error(message),
            ChildDisplayEvent::ToolStarted(event) => self.tool_started(event),
            ChildDisplayEvent::ToolChunk(event) => self.tool_chunk(event),
            ChildDisplayEvent::ToolCompleted(event) => self.tool_completed(event),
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

        let mut projected = SubagentMessage::from_dialog(message);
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

    fn tool_started(&mut self, event: &rcode_protocol::ToolCallStartedEvent) {
        let call_id = event.call.id.as_str();
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
        }
        self.begin_tool_call(call_id);
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(call_id.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return;
        }
        let available = MAX_ITEM_BYTES
            .saturating_sub(base_size)
            .min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes.saturating_add(base_size)));
        let name = prefix(&event.call.name, available);
        if name.len() < event.call.name.len() {
            self.truncated = true;
        }
        let _ = self.push_activity(SubagentActivity::ToolStarted {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
        });
    }

    fn tool_chunk(&mut self, event: &rcode_protocol::ToolOutputChunkEvent) {
        if event.call_id.len().saturating_add(event.stream.len()) > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
        }
        let Some(generation) = self.current_tool_call_generation(&event.call_id) else {
            return;
        };
        if event.chunk.is_empty() {
            return;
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
            if self.append_tool_chunk(index, &event.chunk) {
                self.mark_tool_call_streamed(&event.call_id, generation);
            }
            return;
        }
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(event.call_id.len())
            .saturating_add(event.stream.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return;
        }
        let available = MAX_ITEM_BYTES
            .saturating_sub(base_size)
            .min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes.saturating_add(base_size)));
        let text = prefix(&event.chunk, available);
        if text.len() < event.chunk.len() {
            self.truncated = true;
        }
        if text.is_empty() {
            return;
        }
        let activity = SubagentActivity::ToolChunk {
            call_id: event.call_id.clone(),
            stream: event.stream.clone(),
            text: text.to_owned(),
        };
        if self.push_activity_with_tool_generation(activity, Some(generation)) {
            self.mark_tool_call_streamed(&event.call_id, generation);
        }
    }

    fn append_tool_chunk(&mut self, index: usize, text: &str) -> bool {
        let Some(SubagentActivity::ToolChunk { text: existing, .. }) = self.live.get(index) else {
            return false;
        };
        let text_len = existing.len();
        let fixed_size = activity_size(&self.live[index]).saturating_sub(text_len);
        let max_total = MAX_ITEM_BYTES.saturating_sub(fixed_size).min(
            MAX_CAPTURE_BYTES
                .saturating_sub(self.retained_bytes.saturating_sub(text_len)),
        );
        let appended = prefix(text, max_total.saturating_sub(text_len));
        if appended.len() < text.len() {
            self.truncated = true;
        }
        if appended.is_empty() {
            return false;
        }
        if let Some(SubagentActivity::ToolChunk { text: existing, .. }) = self.live.get_mut(index) {
            existing.push_str(appended);
            self.retained_bytes = self.retained_bytes.saturating_add(appended.len());
            true
        } else {
            false
        }
    }

    fn tool_completed(&mut self, event: &rcode_protocol::ToolCallCompletedEvent) {
        let call_id = event.result.call_id.as_str();
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
        }
        let streamed = self
            .remove_tool_call(call_id)
            .is_some_and(|capture| capture.streamed);
        let delegated = event.feedback == ToolFeedback::Delegated;
        if event.result.truncated {
            self.truncated = true;
        }
        let result_content = if delegated || streamed {
            ""
        } else {
            event.result.output.as_str()
        };
        let base_size = size_of::<SubagentActivity>()
            .saturating_add(size_of::<Option<u64>>())
            .saturating_add(call_id.len());
        if self.item_count() >= MAX_CAPTURE_ITEMS || base_size > MAX_ITEM_BYTES {
            self.truncated = true;
            return;
        }
        let available = MAX_ITEM_BYTES
            .saturating_sub(base_size)
            .min(MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes.saturating_add(base_size)));
        let name = prefix(&event.result.name, available);
        let content = prefix(result_content, available.saturating_sub(name.len()));
        let truncated = event.result.truncated
            || name.len() < event.result.name.len()
            || content.len() < result_content.len();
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
        });
    }

    fn begin_tool_call(&mut self, call_id: &str) -> Option<u64> {
        self.remove_tool_call(call_id);
        let bytes = tool_call_capture_size(call_id);
        if self.active_tool_calls.len() >= MAX_CAPTURE_ITEMS
            || bytes > MAX_ITEM_BYTES
            || self.retained_bytes.saturating_add(bytes) > MAX_CAPTURE_BYTES
        {
            self.truncated = true;
            return None;
        }
        let generation = self.next_tool_generation;
        self.next_tool_generation = self.next_tool_generation.wrapping_add(1).max(1);
        self.retained_bytes = self.retained_bytes.saturating_add(bytes);
        self.active_tool_calls.insert(
            call_id.to_owned(),
            ToolCallCapture {
                generation,
                streamed: false,
            },
        );
        Some(generation)
    }

    fn current_tool_call_generation(&mut self, call_id: &str) -> Option<u64> {
        if let Some(capture) = self.active_tool_calls.get(call_id) {
            Some(capture.generation)
        } else {
            self.begin_tool_call(call_id)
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
        self.retained_bytes = self
            .retained_bytes
            .saturating_sub(tool_call_capture_size(call_id));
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

fn prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn dialog_message_size(message: &DialogMessage) -> usize {
    let mut bytes = size_of::<SubagentMessage>().saturating_add(message.content.len());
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
    bytes
}

fn project_history_with_limits(
    messages: &[DialogMessage],
    current_turn: Option<&TurnId>,
    max_bytes: usize,
    max_items: usize,
) -> (Vec<SubagentMessage>, bool) {
    let mut projected = Vec::with_capacity(messages.len().min(max_items));
    let mut retained_bytes = 0usize;
    let mut truncated = false;

    for message in messages.iter().rev() {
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
        let display_message = SubagentMessage::from_dialog(message);
        let bytes = message_size(&display_message);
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

fn tool_call_capture_size(call_id: &str) -> usize {
    size_of::<String>()
        .saturating_add(size_of::<ToolCallCapture>())
        .saturating_add(call_id.len())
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
        SubagentActivity::ToolStarted { call_id, name } => {
            call_id.len().saturating_add(name.len())
        }
        SubagentActivity::ToolChunk {
            call_id,
            stream,
            text,
        } => call_id
            .len()
            .saturating_add(stream.len())
            .saturating_add(text.len()),
        SubagentActivity::ToolCompleted {
            call_id,
            name,
            content,
            ..
        } => call_id
            .len()
            .saturating_add(name.len())
            .saturating_add(content.len()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{
        AgentId, SessionId, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
        ToolCallStartedEvent, ToolOutputChunkEvent,
    };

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
            },
            duration_ms: 7,
            feedback,
        }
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
            child.clone(),
            Some("task summary".to_string()),
            TurnId::new("turn-a".to_string()),
            None,
            &baseline,
            true,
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
            child.clone(),
            Some("first task".to_string()),
            TurnId::new("turn-first".to_string()),
            None,
            &[],
            true,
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
            child.clone(),
            Some("second task".to_string()),
            TurnId::new("turn-second".to_string()),
            None,
            &[],
            true,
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
            ChildDisplayGeneration(1),
            Some("task summary".to_string()),
            turn_id,
            None,
            &[],
            false,
        );

        state.seed_history(&history);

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

        let (messages, truncated) = ChildDisplays::project_history(&history);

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
            ChildDisplayGeneration(1),
            None,
            TurnId::new("turn-accounting".to_string()),
            None,
            &[],
            true,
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
                    .keys()
                    .map(|call_id| tool_call_capture_size(call_id))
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
            child.clone(),
            Some("tool task".to_string()),
            TurnId::new("turn-tool".to_string()),
            None,
            &[],
            true,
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
        record(&turn_scope, ChildDisplayEvent::ToolStarted(&started));
        for chunk in &chunks {
            record(&turn_scope, ChildDisplayEvent::ToolChunk(chunk));
        }
        record(&turn_scope, ChildDisplayEvent::ToolCompleted(&completed));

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
            child.clone(),
            Some("diagnostic task".to_string()),
            TurnId::new("turn-diagnostics".to_string()),
            None,
            &[],
            true,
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
        record(&turn_scope, ChildDisplayEvent::Error("private hook failure sentinel"));
        record(&turn_scope, ChildDisplayEvent::ToolCompleted(&rejected));
        record(&turn_scope, ChildDisplayEvent::ToolCompleted(&delegated));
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
}
