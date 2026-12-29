//! Display-only child conversation projections and synchronous capture events.
//!
//! Spec: PROTO-API-02, PROTO-API-06

use crate::{
    AgentId, ContextMode, DialogMessage, Role, SessionId, ThinkingDisplay,
    ToolCallCompletedEvent, ToolCallRequest, ToolCallStartedEvent, ToolOutputChunkEvent,
    ToolPresentation, ToolPresentationMode, ToolPresentationStatus, TurnDisplayAnchor, TurnId,
    TurnMetricsView, TURN_DISPLAY_ANCHOR_KEY, THINKING_DISPLAY_KEY,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Public identity and process-local status for one registered child conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSummary {
    pub child_agent_id: AgentId,
    pub parent_agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub context_mode: ContextMode,
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumed_at: Option<u64>,
    /// Whether the latest authoritative terminal recovery outcome reports failure; `None`
    /// means unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<bool>,
    /// Whether input-free retry is currently eligible for an inactive child; `None` means
    /// unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

/// Bounded display projection for one registered child conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentView {
    pub summary: SubagentSummary,
    pub messages: Vec<SubagentMessage>,
    pub live: Vec<SubagentActivity>,
    pub metrics: Vec<TurnMetricsView>,
    pub truncated: bool,
}

/// A safe display projection of one persisted dialog message.
///
/// Tool arguments, timestamps, and arbitrary `DialogMessage::extra` data are excluded; tool
/// messages and validated background-report system messages retain only the typed display
/// presentation without private report provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentMessage {
    pub role: Role,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_call_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<ThinkingDisplay>,
    /// Only a correctly shaped anchor valid for the source message is retained.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<TurnDisplayAnchor>,
    /// Typed display projection for tool messages and validated report system messages; never
    /// set on ordinary user, assistant, or system notices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ToolPresentation>,
}

impl SubagentMessage {
    /// Projects only public display fields from persisted history.
    ///
    /// Tool messages carry a typed presentation snapshot projected from their reserved metadata
    /// before any private extras are discarded. A validated report system message carries its
    /// independent terminal presentation when its provenance matches the owning session and
    /// agent, while private report metadata is excluded from the DTO. Reference projections
    /// retain typed child links while a successful canonical bridge body is removed from every
    /// display field; a confirmed failed reference retains its canonical error diagnostic. A
    /// `backgrounded` acknowledgement is body-free in every display field.
    pub fn from_dialog(message: &DialogMessage) -> Self {
        Self::from_dialog_with(None, message)
    }

    /// Projects only public display fields, validating report ownership for the supplied
    /// session and child agent.
    pub fn from_dialog_for(
        session_id: &SessionId,
        agent_id: &AgentId,
        message: &DialogMessage,
    ) -> Self {
        Self::from_dialog_with(Some((session_id, agent_id)), message)
    }

    fn from_dialog_with(
        expected: Option<(&SessionId, &AgentId)>,
        message: &DialogMessage,
    ) -> Self {
        let thinking = if message.role == Role::Assistant {
            message
                .extra
                .get(THINKING_DISPLAY_KEY)
                .and_then(thinking_display)
                .filter(|display| !display.text.is_empty())
        } else {
            None
        };
        let presentation = match message.role {
            Role::Tool => crate::tool_presentation::child_tool_presentation(message),
            Role::System => match expected {
                Some((session_id, agent_id)) => {
                    crate::tool_presentation::report_projection(
                        session_id,
                        agent_id,
                        message,
                        true,
                    )
                }
                None => message.bg_task_report().and_then(|report| {
                    crate::tool_presentation::report_projection(
                        &report.origin.session_id,
                        &report.origin.agent_id,
                        message,
                        true,
                    )
                }),
            },
            _ => None,
        };
        let is_reference = presentation
            .as_ref()
            .is_some_and(|presentation| {
                presentation.mode == ToolPresentationMode::Reference
            });
        let retains_failed_reference = presentation.as_ref().is_some_and(|presentation| {
            presentation.mode == ToolPresentationMode::Reference
                && presentation.status == ToolPresentationStatus::Failed
        }) && crate::tool_presentation::confirmed_failure_output(message).is_some();
        let is_backgrounded = presentation.as_ref().is_some_and(|presentation| {
            presentation.status == ToolPresentationStatus::Backgrounded
        });
        let content = if is_backgrounded || (is_reference && !retains_failed_reference) {
            String::new()
        } else {
            message.content.clone()
        };

        Self {
            role: message.role,
            content,
            tool_call_names: if message.role == Role::Assistant {
                message
                    .tool_calls
                    .iter()
                    .map(|call| call.name.clone())
                    .collect()
            } else {
                Vec::new()
            },
            thinking,
            anchor: message.turn_display_anchor(),
            presentation,
        }
    }

    /// Reconstitutes a display-only message for shared CLI rendering, never model use.
    pub fn to_dialog(&self) -> DialogMessage {
        let mut message = DialogMessage {
            id: None,
            role: self.role,
            content: self.content.clone(),
            tool_calls: if self.role == Role::Assistant {
                self.tool_call_names
                    .iter()
                    .map(|name| ToolCallRequest {
                        id: String::new(),
                        name: name.clone(),
                        arguments: Map::<String, Value>::new(),
                    })
                    .collect()
            } else {
                Vec::new()
            },
            tool_call_id: None,
            timestamp_ms: 0,
            extra: Map::new(),
        };

        if let Some(thinking) = self
            .thinking
            .as_ref()
            .filter(|thinking| self.role == Role::Assistant && !thinking.text.is_empty())
        {
            message.extra.insert(
                THINKING_DISPLAY_KEY.to_string(),
                serde_json::to_value(thinking).expect("ThinkingDisplay is JSON serializable"),
            );
        }
        if let Some(anchor) = self
            .anchor
            .as_ref()
            .filter(|anchor| anchor.is_valid_for_message(&message))
        {
            message.extra.insert(
                TURN_DISPLAY_ANCHOR_KEY.to_string(),
                serde_json::to_value(anchor).expect("TurnDisplayAnchor is JSON serializable"),
            );
        }
        message
    }
}

fn thinking_display(value: &Value) -> Option<ThinkingDisplay> {
    let object = value.as_object()?;
    let turn_id = TurnId(object.get("turn_id")?.as_str()?.to_owned());
    let text = object.get("text")?.as_str()?;
    Some(ThinkingDisplay {
        turn_id,
        text: text.to_owned(),
    })
}

/// Live display activity captured from one child execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum SubagentActivity {
    Message(SubagentMessage),
    Thinking(String),
    Answer(String),
    Error(String),
    ToolStarted {
        call_id: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        presentation: Option<ToolPresentation>,
    },
    ToolChunk {
        call_id: String,
        stream: String,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        presentation: Option<ToolPresentation>,
    },
    ToolCompleted {
        call_id: String,
        name: String,
        is_error: bool,
        content: String,
        truncated: bool,
        duration_ms: u64,
        delegated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        presentation: Option<ToolPresentation>,
    },
}

/// Borrowed producer event captured synchronously for child display.
#[derive(Debug)]
pub enum ChildDisplayEvent<'a> {
    Input(&'a str),
    System(&'a str),
    Thinking(&'a str),
    Answer(&'a str),
    Completed(&'a DialogMessage),
    Error(&'a str),
    ToolStarted {
        event: &'a ToolCallStartedEvent,
        presentation: Option<&'a ToolPresentation>,
    },
    ToolChunk {
        event: &'a ToolOutputChunkEvent,
        presentation: Option<&'a ToolPresentation>,
    },
    ToolCompleted {
        event: &'a ToolCallCompletedEvent,
        presentation: Option<&'a ToolPresentation>,
    },
}

/// Synchronous display-only sink installed in an execution's child turn scope.
pub trait ChildDisplaySink: Send + Sync {
    fn record(&self, event: ChildDisplayEvent<'_>);
}
