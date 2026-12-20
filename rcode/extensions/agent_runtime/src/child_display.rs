use crate::util::lock_or_recover;
use rcode_core::{Scope, StateKey};
use rcode_protocol::{
    keys, ChildDisplayEvent, ChildDisplaySink, DialogMessage, Role, SubagentActivity,
    SubagentMessage, ThinkingDisplay, ToolFeedback, ToolPresentation, ToolPresentationMode,
    ToolPresentationStatus, ToolReference, TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId,
    THINKING_DISPLAY_KEY, TOOL_PRESENTATION_KEY,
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
const MAX_ACTIVITY_PRESENTATION_BYTES: usize = MAX_ITEM_BYTES / 2;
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

    fn tool_started(
        &mut self,
        event: &rcode_protocol::ToolCallStartedEvent,
        presentation: Option<&ToolPresentation>,
    ) {
        let call_id = event.call.id.as_str();
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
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
            return;
        }
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return;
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
    }

    fn tool_chunk(
        &mut self,
        event: &rcode_protocol::ToolOutputChunkEvent,
        presentation: Option<&ToolPresentation>,
    ) {
        if event.call_id.len().saturating_add(event.stream.len()) > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
        }
        let Some(generation) = self.current_tool_call_generation(&event.call_id, presentation)
        else {
            return;
        };
        let reference = self
            .active_tool_calls
            .get(&event.call_id)
            .is_some_and(|capture| capture.reference)
            || presentation.is_some_and(presentation_is_reference);
        if reference {
            // Reference presentations never carry bridge content or chunks into a parent view.
            return;
        }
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
            if self.append_tool_chunk(index, &event.chunk, presentation, false) {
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
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return;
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
            return;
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

    fn tool_completed(
        &mut self,
        event: &rcode_protocol::ToolCallCompletedEvent,
        presentation: Option<&ToolPresentation>,
    ) {
        let call_id = event.result.call_id.as_str();
        if call_id.len() > MAX_ITEM_BYTES / 2 {
            self.truncated = true;
            return;
        }
        let capture = self.remove_tool_call(call_id);
        let tracked_reference = capture
            .as_ref()
            .is_some_and(|capture| capture.reference);
        let tracked_presentation = capture
            .as_ref()
            .and_then(|capture| capture.presentation.clone());
        let streamed = capture.as_ref().is_some_and(|capture| capture.streamed);
        let reference =
            tracked_reference || presentation.is_some_and(presentation_is_reference);
        let delegated = event.feedback == ToolFeedback::Delegated;
        if event.result.truncated {
            self.truncated = true;
        }
        let result_content = if reference || delegated || streamed {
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
        let total_cap = MAX_ITEM_BYTES.min(
            MAX_CAPTURE_BYTES.saturating_sub(self.retained_bytes),
        );
        if base_size > total_cap {
            self.truncated = true;
            return;
        }
        let room = total_cap.saturating_sub(base_size);

        let source_presentation = match presentation {
            Some(snapshot) => Some(snapshot),
            None => tracked_presentation.as_ref(),
        };
        let mut completed_presentation = source_presentation.and_then(|snapshot| {
            bounded_presentation(
                snapshot,
                reference,
                room.min(MAX_ACTIVITY_PRESENTATION_BYTES),
                None,
            )
            .map(|(snapshot, _)| snapshot)
        });
        if let Some(snapshot) = completed_presentation.as_mut() {
            if let Some(tracked) = tracked_presentation.as_ref() {
                extend_presentation_references(snapshot, &tracked.references);
            }
            let previous_status = snapshot.status;
            let terminal_status = if event.result.is_error {
                ToolPresentationStatus::Failed
            } else {
                ToolPresentationStatus::Succeeded
            };
            snapshot.status = terminal_status;
            if snapshot.summary == tool_presentation_status_label(previous_status) {
                snapshot.summary = tool_presentation_status_label(terminal_status).to_string();
            }
            snapshot.truncated = event.result.truncated;
            snapshot.duration_ms = Some(event.duration_ms);
            snapshot.revision = snapshot.revision.saturating_add(1);
            if reference {
                snapshot.mode = ToolPresentationMode::Reference;
            }
            snapshot.content = None;
        }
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

fn prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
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
    if let Some(presentation) = message.presentation.as_ref() {
        bytes = bytes.saturating_add(tool_presentation_size(presentation));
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

fn presentation_is_reference(presentation: &ToolPresentation) -> bool {
    presentation.mode == ToolPresentationMode::Reference
}

fn tool_presentation_status_label(status: ToolPresentationStatus) -> &'static str {
    match status {
        ToolPresentationStatus::Running => "running",
        ToolPresentationStatus::Succeeded => "succeeded",
        ToolPresentationStatus::Failed => "failed",
        ToolPresentationStatus::Cancelled => "cancelled",
        ToolPresentationStatus::OutcomeUnknown => "outcome_unknown",
    }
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
        .saturating_add(presentation.summary.len())
        .saturating_add(
            presentation
                .parent_execution_id
                .as_ref()
                .map_or(0, String::len),
        );
    for reference in &presentation.references {
        bytes = bytes
            .saturating_add(size_of::<ToolReference>())
            .saturating_add(match reference {
                ToolReference::Subagent { child_agent_id } => child_agent_id.0.len(),
            });
    }
    bytes
}

fn tool_presentation_size(presentation: &ToolPresentation) -> usize {
    tool_presentation_base_size(presentation)
        .saturating_add(presentation.content.as_ref().map_or(0, String::len))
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
    };
    let base = tool_presentation_base_size(&copy);
    if base > max_bytes {
        return None;
    }
    let mut clipped = false;
    if !reference {
        if let (Some(limit), Some(content)) =
            (content_limit, presentation.content.as_deref())
        {
            let limit = limit.min(max_bytes.saturating_sub(base));
            if limit > 0 && !content.is_empty() {
                let piece = prefix(content, limit);
                if piece.len() < content.len() {
                    copy.truncated = true;
                    clipped = true;
                }
                copy.content = Some(piece.to_owned());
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

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{
        AgentId, SessionId, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
        ToolCallStartedEvent, ToolOutputChunkEvent, ToolPresentation, ToolPresentationHints,
        ToolPresentationMode, ToolPresentationOwner, ToolPresentationStatus, ToolReference,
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
                    .iter()
                    .map(|(call_id, capture)| tool_call_capture_size(call_id, capture))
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
            child.clone(),
            Some("reference task".to_string()),
            turn_id.clone(),
            None,
            &[],
            true,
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
            summary: Some("child subagent execution".to_string()),
        });
        let mut started_snapshot = handle.snapshot();
        assert_eq!(started_snapshot.mode, ToolPresentationMode::Reference);
        started_snapshot.content = Some("started bridge body sentinel".to_string());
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

        let display = displays.snapshot(&child);
        assert_eq!(display.live.len(), 2);
        assert!(matches!(
            &display.live[0],
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } if presentation.mode == ToolPresentationMode::Reference
                && presentation.content.is_none()
                && presentation.references.is_empty()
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
        ] {
            assert!(!rendered.contains(sentinel), "debug leaked {sentinel}");
            assert!(!encoded.contains(sentinel), "json leaked {sentinel}");
        }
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
            session_id,
            child,
            turn_id,
            "exec-settled".to_string(),
            None,
            false,
            &call,
        ));
        owner.handle().configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Launch child".to_string()),
            summary: Some("child subagent execution".to_string()),
        });
        owner.handle().add_child(nested.clone());
        let result = ToolCallResult {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output: "child agent id: nested-child-settled\nsubagent status: completed\nB answer sentinel"
                .to_string(),
            is_error: false,
            truncated: false,
        };
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("reference presentation seals");
        let mut message = DialogMessage::tool_result(&result, 1);
        sealed.write_metadata(&mut message);
        assert!(message.content.contains("B answer sentinel"));

        let (projected, truncated) = ChildDisplays::project_history(&[message]);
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
}
