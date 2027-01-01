//! `PROTO-ACC-01`: serialization round-trips for every `PROTO-API-01` DTO and every serializable
//! `PROTO-API-03` event payloads, including `PROTO-API-12` lifecycle correlation and activity completion.
//!
//! CTR-INV-07: each test only builds local in-memory values and shares no global state.

use rcode_core::ScopeId;
use rcode_protocol::*;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::Arc;

/// Serializes then deserializes a DTO, asserting the value survives unchanged.
fn assert_roundtrip<T>(value: T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let encoded = serde_json::to_string(&value).expect("DTO must serialize");
    let decoded: T = serde_json::from_str(&encoded).expect("DTO must deserialize");
    assert_eq!(decoded, value, "DTO changed across a JSON round-trip");
}

fn assert_lifecycle_roundtrip<T>(value: T, expected_operation_id: Option<OperationId>)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let encoded = serde_json::to_value(&value).expect("event must serialize");
    match &expected_operation_id {
        Some(operation_id) => {
            assert_eq!(encoded.get("operation_id"), Some(&json!(operation_id)));
        }
        None => assert!(encoded.get("operation_id").is_none()),
    }
    let decoded: T = serde_json::from_value(encoded).expect("event must deserialize");
    assert_eq!(decoded, value);
}

fn args(entries: &[(&str, Value)]) -> Map<String, Value> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

fn scope_id(raw: u64) -> ScopeId {
    serde_json::from_value(json!(raw)).expect("ScopeId deserializes from its raw value")
}

fn sample_meta() -> SessionMeta {
    let mut metadata = BTreeMap::new();
    metadata.insert("origin".to_string(), "unit-test".to_string());

    let mut extra = Map::new();
    extra.insert("retention_days".to_string(), json!(30));

    SessionMeta {
        session_id: SessionId::new("session-1"),
        title: Some("Protocol tests".to_string()),
        directory: Some(PathBuf::from("/workspace/session")),
        created_at_ms: 1_700_000_000_000,
        tags: vec!["test".to_string(), "protocol".to_string()],
        metadata,
        extra,
    }
}

fn sample_call() -> ToolCallRequest {
    ToolCallRequest {
        id: "call-1".to_string(),
        name: "read_file".to_string(),
        arguments: args(&[("path", json!("/workspace/notes.md")), ("limit", json!(10))]),
    }
}

fn sample_result() -> ToolCallResult {
    ToolCallResult {
        call_id: "call-1".to_string(),
        name: "read_file".to_string(),
        output: "file contents".to_string(),
        is_error: false,
        truncated: true,
        images: Vec::new(),
    }
}

fn metric_count(known_sum: u64, reported_responses: u64, overflowed: bool) -> TurnMetricCount {
    TurnMetricCount {
        known_sum,
        reported_responses,
        overflowed,
    }
}

fn turn_metrics_record(totals: TurnMetricsTotals) -> TurnMetricsRecord {
    TurnMetricsRecord {
        record_id: "record-1".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 10,
        duration_ms: 1,
        totals,
        response_ledger: false,
        intervals: Vec::new(),
    }
}

fn sample_turn_metrics_view() -> TurnMetricsView {
    TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(8, 1, false),
        output_tokens: metric_count(3, 1, false),
        cache_read_input_tokens: metric_count(5, 1, false),
        cache_write_input_tokens: metric_count(2, 1, false),
        ..TurnMetricsTotals::default()
    }))
}

fn root_turn_display_anchor(kind: TurnDisplayAnchorKind) -> TurnDisplayAnchor {
    TurnDisplayAnchor {
        session_id: SessionId::new("session/opaque"),
        agent_id: AgentId::new("agent/root"),
        turn_id: TurnId::new("turn reused"),
        record_id: "record/root:1".to_string(),
        root_record_id: "record/root:1".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind,
        root_reply_ordinal: None,
        interval_index: None,
    }
}

#[test]
fn identifiers_roundtrip() {
    let session = SessionId::new("session-1");
    assert_roundtrip(session.clone());
    assert_eq!(session, SessionId("session-1".to_string()));
    assert_roundtrip(AgentId::new("agent-1"));
    assert_roundtrip(TurnId::new("turn-1"));
}

#[test]
fn scalar_enums_use_the_contract_wire_names() {
    for (role, wire) in [
        (Role::System, "system"),
        (Role::User, "user"),
        (Role::Assistant, "assistant"),
        (Role::Tool, "tool"),
    ] {
        assert_eq!(serde_json::to_value(role).expect("serialize"), json!(wire));
        assert_roundtrip(role);
    }

    for (mode, wire) in [
        (ContextMode::Isolated, "isolated"),
        (ContextMode::ForkedSnapshot, "forked_snapshot"),
        (ContextMode::SharedWorkspace, "shared_workspace"),
    ] {
        assert_eq!(serde_json::to_value(mode).expect("serialize"), json!(wire));
        assert_roundtrip(mode);
    }

    for (reason, wire) in [
        (FinishReason::Stop, "stop"),
        (FinishReason::ToolCalls, "tool_calls"),
        (FinishReason::MaxTokens, "max_tokens"),
        (FinishReason::Cancelled, "cancelled"),
        (FinishReason::Error, "error"),
    ] {
        assert_eq!(serde_json::to_value(reason).expect("serialize"), json!(wire));
        assert_roundtrip(reason);
    }

    for (status, wire) in [
        (TurnCompletionStatus::Completed, "completed"),
        (TurnCompletionStatus::ShortCircuited, "short_circuited"),
        (TurnCompletionStatus::Cancelled, "cancelled"),
        (
            TurnCompletionStatus::MaxIterationsReached,
            "max_iterations_reached",
        ),
        (TurnCompletionStatus::Failed, "failed"),
    ] {
        assert_eq!(serde_json::to_value(status).expect("serialize"), json!(wire));
        assert_roundtrip(status);
    }
}

#[test]
fn thinking_levels_and_model_specs_use_canonical_strings() {
    for (level, wire) in [
        (ThinkingLevel::None, "none"),
        (ThinkingLevel::Minimal, "minimal"),
        (ThinkingLevel::Low, "low"),
        (ThinkingLevel::Medium, "medium"),
        (ThinkingLevel::High, "high"),
        (ThinkingLevel::Xhigh, "xhigh"),
        (ThinkingLevel::Max, "max"),
    ] {
        assert_eq!(level.as_str(), wire);
        assert_eq!(level.to_string(), wire);
        assert_eq!(wire.parse::<ThinkingLevel>().expect("parse thinking level"), level);
        assert_eq!(serde_json::to_value(&level).expect("serialize"), json!(wire));
        assert_roundtrip(level);
    }

    assert_eq!(ThinkingLevel::parse("default"), None);
    assert_eq!(ThinkingLevel::parse("auto"), None);
    assert!("default".parse::<ThinkingLevel>().is_err());
    assert!("auto".parse::<ThinkingLevel>().is_err());
    assert!(serde_json::from_value::<ThinkingLevel>(json!("default")).is_err());
    let previously_rejected = "invalid".parse::<ThinkingLevel>().expect("parse custom level");
    assert_eq!(
        previously_rejected,
        ThinkingLevel::Custom("invalid".to_string())
    );
    for invalid in [
        "",
        "has whitespace",
        "tab\tvalue",
        "line\nvalue",
        "bad\0value",
        "bad:value",
        "bad,value",
    ] {
        assert_eq!(ThinkingLevel::parse(invalid), None, "invalid effort token: {invalid:?}");
        assert!(
            serde_json::to_value(ThinkingLevel::Custom(invalid.to_string())).is_err(),
            "invalid custom effort must not serialize: {invalid:?}"
        );
        assert!(
            serde_json::from_value::<ThinkingLevel>(json!(invalid)).is_err(),
            "invalid effort token must not deserialize: {invalid:?}"
        );
    }
    let custom_wire = "Reasoning-XL_v2";
    let custom = ThinkingLevel::parse(custom_wire).expect("parse custom thinking level");
    assert_eq!(custom, ThinkingLevel::Custom(custom_wire.to_string()));
    assert_eq!(custom.as_str(), custom_wire);
    assert_eq!(custom.to_string(), custom_wire);
    assert_eq!(serde_json::to_value(&custom).expect("serialize custom"), json!(custom_wire));
    assert_roundtrip(custom);

    let parsed = ModelSpec::parse(" openai/gpt-4.1:high ").expect("parse model target");
    assert_eq!(parsed.provider, "openai");
    assert_eq!(parsed.model, "gpt-4.1");
    assert_eq!(parsed.thinking_level, Some(ThinkingLevel::High));
    assert_eq!(parsed.to_string(), "openai/gpt-4.1:high");
    assert_roundtrip(parsed.clone());

    let default_model = ModelSpec::parse("openai/gpt-4.1:default").expect("parse default level");
    assert_eq!(default_model.thinking_level, None);
    assert_eq!(default_model.to_string(), "openai/gpt-4.1:default");

    let auto_model = ModelSpec::parse("openai/gpt-4.1:auto").expect("parse auto level");
    assert_eq!(auto_model.thinking_level, None);
    assert_eq!(auto_model.to_string(), "openai/gpt-4.1:default");

    let explicit_none = ModelSpec::parse("openai/gpt-4.1:none").expect("parse explicit none");
    assert_eq!(explicit_none.thinking_level, Some(ThinkingLevel::None));
    assert_eq!(explicit_none.to_string(), "openai/gpt-4.1:none");

    let custom_model = ModelSpec::parse("openai/gpt-4.1:bogus").expect("parse custom level");
    assert_eq!(
        custom_model.thinking_level,
        Some(ThinkingLevel::Custom("bogus".to_string()))
    );
    assert_eq!(custom_model.to_string(), "openai/gpt-4.1:bogus");
    assert_roundtrip(custom_model.clone());

    let previously_rejected =
        ModelSpec::parse("ollama/llama3:latest").expect("parse custom model suffix");
    assert_eq!(previously_rejected.model, "llama3");
    assert_eq!(
        previously_rejected.thinking_level,
        Some(ThinkingLevel::Custom("latest".to_string()))
    );
    assert_eq!(previously_rejected.to_string(), "ollama/llama3:latest");

    let tagged_model = ModelSpec::parse("ollama/llama3:8b:low").expect("parse tagged model");
    assert_eq!(tagged_model.model, "llama3:8b");
    assert_eq!(tagged_model.thinking_level, Some(ThinkingLevel::Low));
    assert_eq!(tagged_model.to_string(), "ollama/llama3:8b:low");

    let slash_model =
        ModelSpec::parse("openai/organization/gpt-4.1:medium").expect("parse slash model ID");
    assert_eq!(slash_model.model, "organization/gpt-4.1");
    assert_eq!(slash_model.thinking_level, Some(ThinkingLevel::Medium));
    assert_eq!(slash_model.to_string(), "openai/organization/gpt-4.1:medium");

    for raw in [
        "",
        " ",
        "openai",
        "/model:high",
        "openai/",
        "open ai/model:high",
        "openai/gpt 4.1:high",
        "openai/gpt-4.1",
        "openai/gpt-4.1:",
        "openai/gpt-4.1:bad level",
        "openai/gpt-4.1:bad,level",
    ] {
        assert!(matches!(
            ModelSpec::parse(raw),
            Err(rcode_core::CoreError::Config(_))
        ), "invalid model target should be rejected: {raw:?}");
    }

    let models = ModelSpec::parse_list(
        " openai/gpt-4.1:high,anthropic/claude-sonnet-4:auto,ollama/llama3:8b:low,openai/org/gpt-4.1:none,openai/gpt-4.1:Reasoning-XL_v2 ",
    )
    .expect("parse model list");
    assert_eq!(
        ModelSpec::format_list(&models),
        "openai/gpt-4.1:high,anthropic/claude-sonnet-4:default,ollama/llama3:8b:low,openai/org/gpt-4.1:none,openai/gpt-4.1:Reasoning-XL_v2"
    );
    assert!(ModelSpec::parse_list(" \t\n").expect("empty model list").is_empty());
    assert!(matches!(
        ModelSpec::parse_list("openai/gpt-4.1:high,,anthropic/claude-sonnet-4:default"),
        Err(rcode_core::CoreError::Config(_))
    ));
    assert!(matches!(
        ModelSpec::parse_list("openai/gpt-4.1:high,anthropic/claude-sonnet-4"),
        Err(rcode_core::CoreError::Config(_))
    ));
}

#[test]
fn session_model_config_roundtrips_and_maps_metadata() {
    let config = SessionModelConfig {
        primary: Some(ModelSpec::parse("openai/o3:high").expect("parse primary")),
        fallbacks: ModelSpec::parse_list(
            "anthropic/claude-sonnet-4:auto,ollama/llama3:8b:low,custom/model:reasoning-v2",
        )
        .expect("parse fallbacks"),
    };
    assert_roundtrip(config.clone());

    let mut metadata = BTreeMap::new();
    metadata.insert(session_metadata_keys::MODEL.to_string(), "openai/o3:high".to_string());
    metadata.insert(
        session_metadata_keys::MODEL_FALLBACKS.to_string(),
        "anthropic/claude-sonnet-4:default,ollama/llama3:8b:low,custom/model:reasoning-v2".to_string(),
    );
    metadata.insert("origin".to_string(), "test".to_string());
    assert_eq!(SessionModelConfig::from_metadata(&metadata).expect("read model metadata"), config);

    let mut applied = BTreeMap::new();
    config.apply_to_metadata(&mut applied);
    assert_eq!(
        applied.get(session_metadata_keys::MODEL).map(String::as_str),
        Some("openai/o3:high")
    );
    assert_eq!(
        applied.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str),
        Some("anthropic/claude-sonnet-4:default,ollama/llama3:8b:low,custom/model:reasoning-v2")
    );

    let mut aliases = BTreeMap::new();
    aliases.insert(session_metadata_keys::MODEL.to_string(), "openai/o3:auto".to_string());
    aliases.insert(
        session_metadata_keys::MODEL_FALLBACKS.to_string(),
        "anthropic/claude-sonnet-4:default".to_string(),
    );
    let alias_config = SessionModelConfig::from_metadata(&aliases).expect("read aliases");
    assert!(alias_config.primary.is_some());
    assert_eq!(
        alias_config.primary.as_ref().expect("primary model").thinking_level,
        None
    );
    assert_eq!(alias_config.fallbacks[0].thinking_level, None);
    let mut canonical = BTreeMap::new();
    alias_config.apply_to_metadata(&mut canonical);
    assert_eq!(
        canonical.get(session_metadata_keys::MODEL).map(String::as_str),
        Some("openai/o3:default")
    );
    assert_eq!(
        canonical.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str),
        Some("anthropic/claude-sonnet-4:default")
    );

    let mut blank_primary = BTreeMap::new();
    blank_primary.insert(session_metadata_keys::MODEL.to_string(), "  ".to_string());
    assert!(matches!(
        SessionModelConfig::from_metadata(&blank_primary),
        Err(rcode_core::CoreError::Config(_))
    ));

    for (key, raw) in [
        (session_metadata_keys::MODEL, "openai/o3"),
        (session_metadata_keys::MODEL_FALLBACKS, "anthropic/model"),
        (
            session_metadata_keys::MODEL_FALLBACKS,
            "anthropic/model:high,openai/o3",
        ),
    ] {
        let mut reserved_metadata = BTreeMap::new();
        reserved_metadata.insert(key.to_string(), raw.to_string());
        assert!(matches!(
            SessionModelConfig::from_metadata(&reserved_metadata),
            Err(rcode_core::CoreError::Config(_))
        ), "invalid reserved model metadata should be rejected: {raw:?}");
    }

    let mut clearable = BTreeMap::new();
    clearable.insert(session_metadata_keys::MODEL.to_string(), "openai/o3:default".to_string());
    clearable.insert(
        session_metadata_keys::MODEL_FALLBACKS.to_string(),
        "anthropic/model:default".to_string(),
    );
    clearable.insert("origin".to_string(), "test".to_string());
    SessionModelConfig { primary: None, fallbacks: Vec::new() }.apply_to_metadata(&mut clearable);
    assert!(!clearable.contains_key(session_metadata_keys::MODEL));
    assert_eq!(
        clearable.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str),
        Some(""),
        "an empty fallback list is stored as a present empty string"
    );
    assert_eq!(clearable.get("origin").map(String::as_str), Some("test"));
    assert_eq!(
        SessionModelConfig::from_metadata(&clearable).expect("read present empty fallbacks"),
        SessionModelConfig { primary: None, fallbacks: Vec::new() }
    );

    let patch = SessionModelPatch {
        primary: ModelFieldPatch::SetIfAbsent(
            ModelSpec::parse("openai/o3:high").expect("parse primary"),
        ),
        fallbacks: ModelFieldPatch::SetIfAbsent(
            ModelSpec::parse_list("anthropic/claude-sonnet-4:auto").expect("parse fallbacks"),
        ),
    };
    let encoded = serde_json::to_value(&patch).expect("serialize session model patch");
    assert!(encoded["primary"].get("set_if_absent").is_some());
    assert!(encoded["fallbacks"].get("set_if_absent").is_some());
    assert_roundtrip(patch);
}

#[test]
fn conversation_dtos_roundtrip() {
    assert_roundtrip(TokenUsage {
        input_tokens: 128,
        output_tokens: 59,
        measured: TokenMeasurements::default(),
    });
    assert_roundtrip(TokenUsage::default());
    assert_roundtrip(sample_call());
    assert_roundtrip(sample_result());

    let result = sample_result();
    let messages = [
        DialogMessage::system("be concise", 1),
        DialogMessage::user("read the notes", 2),
        DialogMessage::assistant("reading", vec![sample_call()], 3),
        DialogMessage::tool_result(&result, 4),
    ];

    assert_eq!(messages[0].role, Role::System);
    assert_eq!(messages[1].role, Role::User);
    assert_eq!(messages[2].role, Role::Assistant);
    assert_eq!(messages[2].tool_calls, vec![sample_call()]);
    assert_eq!(messages[3].role, Role::Tool);
    assert_eq!(messages[3].content, "file contents");
    assert_eq!(messages[3].tool_call_id.as_deref(), Some("call-1"));

    for message in messages {
        assert_roundtrip(message);
    }

    let display = ThinkingDisplay {
        turn_id: TurnId::new("turn-1"),
        text: "weighing the alternatives".to_string(),
    };
    assert_eq!(THINKING_DISPLAY_KEY, "thinking_display");
    assert_roundtrip(display.clone());

    let mut extra = Map::new();
    extra.insert(
        THINKING_DISPLAY_KEY.to_string(),
        serde_json::to_value(&display).expect("serialize thinking display"),
    );
    extra.insert("origin".to_string(), json!("reasoning-trace"));
    let annotated = DialogMessage {
        extra,
        ..DialogMessage::assistant("final answer", Vec::new(), 5)
    };

    let encoded = serde_json::to_value(&annotated).expect("serialize annotated assistant");
    assert_eq!(encoded["content"], json!("final answer"));
    assert_eq!(
        encoded["extra"][THINKING_DISPLAY_KEY],
        json!({"turn_id": "turn-1", "text": "weighing the alternatives"})
    );
    assert_eq!(encoded["extra"]["origin"], json!("reasoning-trace"));
    assert_roundtrip(annotated);

    let legacy: DialogMessage = serde_json::from_value(json!({
        "role": "assistant",
        "content": "older answer",
        "timestamp_ms": 6
    }))
    .expect("legacy assistant message without metadata stays readable");
    assert!(!legacy.extra.contains_key(THINKING_DISPLAY_KEY));
    assert_roundtrip(legacy);
}

#[test]
fn turn_display_anchor_shape_origin_and_legacy_handling() {
    assert_eq!(TURN_DISPLAY_ANCHOR_KEY, "turn_display_anchor");
    let anchor = root_turn_display_anchor(TurnDisplayAnchorKind::ExecutionInput);
    assert_roundtrip(anchor.clone());
    assert_eq!(
        serde_json::to_value(&anchor).expect("serialize anchor"),
        json!({
            "session_id": "session/opaque",
            "agent_id": "agent/root",
            "turn_id": "turn reused",
            "record_id": "record/root:1",
            "root_record_id": "record/root:1",
            "kind": "execution_input"
        })
    );

    let mut message = DialogMessage::user("accepted input", 1);
    message.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(&anchor).expect("serialize message anchor"),
    );
    message
        .extra
        .insert("custom".to_string(), json!({"retained": true}));
    assert_eq!(message.turn_display_anchor(), Some(anchor.clone()));
    let wire = serde_json::to_value(&message).expect("serialize anchored message");
    assert_eq!(wire["extra"]["custom"], json!({"retained": true}));
    assert_eq!(wire["extra"][TURN_DISPLAY_ANCHOR_KEY]["record_id"], "record/root:1");
    let decoded: DialogMessage =
        serde_json::from_value(wire).expect("deserialize anchored message");
    assert_eq!(decoded.turn_display_anchor(), Some(anchor.clone()));

    assert!(anchor.matches_execution(
        &SessionId::new("session/opaque"),
        &AgentId::new("agent/root"),
        &TurnId::new("turn reused"),
        "record/root:1",
        "record/root:1",
    ));
    assert!(!anchor.matches_execution(
        &SessionId::new("session/opaque"),
        &AgentId::new("agent/fork"),
        &TurnId::new("turn reused"),
        "record/root:1",
        "record/root:1",
    ));
    assert!(!anchor.matches_execution(
        &SessionId::new("different-session"),
        &AgentId::new("agent/root"),
        &TurnId::new("turn reused"),
        "record/root:1",
        "record/root:1",
    ));
    assert!(!anchor.matches_execution(
        &SessionId::new("session/opaque"),
        &AgentId::new("agent/root"),
        &TurnId::new("different-turn"),
        "record/root:1",
        "record/root:1",
    ));
    assert!(!anchor.matches_execution(
        &SessionId::new("session/opaque"),
        &AgentId::new("agent/root"),
        &TurnId::new("turn reused"),
        "different-record",
        "record/root:1",
    ));
    assert!(!anchor.matches_execution(
        &SessionId::new("session/opaque"),
        &AgentId::new("agent/root"),
        &TurnId::new("turn reused"),
        "record/root:1",
        "different-root",
    ));

    let legacy = DialogMessage::user("older input", 2);
    assert_eq!(legacy.turn_display_anchor(), None);
    let mut malformed = legacy.clone();
    malformed
        .extra
        .insert(TURN_DISPLAY_ANCHOR_KEY.to_string(), json!([]));
    assert_eq!(malformed.turn_display_anchor(), None);

    let mut unknown_field = serde_json::to_value(&anchor).expect("serialize anchor");
    unknown_field
        .as_object_mut()
        .expect("anchor serializes as object")
        .insert("unexpected".to_string(), json!(true));
    assert!(serde_json::from_value::<TurnDisplayAnchor>(unknown_field.clone()).is_err());
    let mut malformed = legacy.clone();
    malformed
        .extra
        .insert(TURN_DISPLAY_ANCHOR_KEY.to_string(), unknown_field);
    assert_eq!(malformed.turn_display_anchor(), None);

    let assistant = DialogMessage::assistant("final answer", Vec::new(), 3);
    let final_anchor = root_turn_display_anchor(TurnDisplayAnchorKind::FinalReply);
    assert!(final_anchor.is_valid_for_message(&assistant));
    assert!(!anchor.is_valid_for_message(&assistant));
    assert!(!final_anchor.is_valid_for_message(&DialogMessage::assistant(
        "",
        Vec::new(),
        4,
    )));
    assert!(!final_anchor.is_valid_for_message(&DialogMessage::assistant(
        "has tools",
        vec![sample_call()],
        5,
    )));

    let mut indexed_final = final_anchor.clone();
    indexed_final.interval_index = Some(1);
    assert!(indexed_final.is_valid_for_message(&assistant));
    assert_roundtrip(indexed_final.clone());
    let encoded_indexed =
        serde_json::to_value(&indexed_final).expect("serialize indexed final anchor");
    assert_eq!(encoded_indexed["interval_index"], json!(1));
    let mut indexed_message = DialogMessage::assistant("indexed final", Vec::new(), 7);
    indexed_message.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        encoded_indexed.clone(),
    );
    assert_eq!(
        indexed_message.turn_display_anchor(),
        Some(indexed_final.clone())
    );

    let mut legacy_anchored = DialogMessage::assistant("legacy final", Vec::new(), 8);
    legacy_anchored.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(&final_anchor).expect("serialize legacy final anchor"),
    );
    assert_eq!(
        legacy_anchored.turn_display_anchor(),
        Some(final_anchor.clone())
    );

    let mut indexed_input = anchor.clone();
    indexed_input.interval_index = Some(0);
    let input_message = DialogMessage::user("new input", 9);
    assert!(!indexed_input.is_valid_for_message(&input_message));
    let mut indexed_input_message = input_message;
    indexed_input_message.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(&indexed_input).expect("serialize indexed input anchor"),
    );
    assert_eq!(indexed_input_message.turn_display_anchor(), None);

    for malformed_index in [
        json!(-1),
        json!(1.5),
        json!("0"),
        json!(true),
        json!([0]),
        json!(u64::from(u32::MAX) + 1),
    ] {
        let mut malformed_anchor = encoded_indexed.clone();
        malformed_anchor
            .as_object_mut()
            .expect("anchor serializes as object")
            .insert("interval_index".to_string(), malformed_index);
        assert!(
            serde_json::from_value::<TurnDisplayAnchor>(malformed_anchor.clone()).is_err(),
            "interval_index must be a u32"
        );
        let mut malformed_final = DialogMessage::assistant("final", Vec::new(), 10);
        malformed_final
            .extra
            .insert(TURN_DISPLAY_ANCHOR_KEY.to_string(), malformed_anchor);
        assert_eq!(malformed_final.turn_display_anchor(), None);
    }

    let child_final = TurnDisplayAnchor {
        agent_id: AgentId::new("agent/child"),
        record_id: "record/child:1".to_string(),
        parent_record_id: Some("record/root:1".to_string()),
        parent_agent_id: Some(AgentId::new("agent/root")),
        root_reply_ordinal: Some(1),
        ..final_anchor
    };
    assert!(child_final.is_valid_for_message(&assistant));
    let child_indexed = TurnDisplayAnchor {
        interval_index: Some(2),
        ..child_final.clone()
    };
    assert!(child_indexed.is_valid_for_message(&assistant));
    let child_without_ordinal = TurnDisplayAnchor {
        root_reply_ordinal: None,
        ..child_final.clone()
    };
    assert!(!child_without_ordinal.is_valid_for_message(&assistant));
    let child_input = TurnDisplayAnchor {
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        ..child_final.clone()
    };
    let child_task = DialogMessage::user("child task", 6);
    assert!(child_input.is_valid_for_message(&child_task));
    assert!(!child_input.is_valid_for_message(&assistant));
    let child_input_with_ordinal = TurnDisplayAnchor {
        root_reply_ordinal: Some(1),
        ..child_input
    };
    assert!(!child_input_with_ordinal.is_valid_for_message(&child_task));

    let child_same_as_root = TurnDisplayAnchor {
        record_id: "record/root:1".to_string(),
        ..child_final.clone()
    };
    assert!(!child_same_as_root.is_valid_for_message(&assistant));
    let partial_parent = TurnDisplayAnchor {
        parent_agent_id: None,
        ..child_final
    };
    assert!(!partial_parent.is_valid_for_message(&assistant));
}

#[test]
fn session_agent_and_turn_state_roundtrip() {
    assert_roundtrip(sample_meta());

    let child_context = AgentContextState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-child"),
        parent_agent_id: Some(AgentId::new("agent-root")),
        depth: 2,
        context_mode: ContextMode::ForkedSnapshot,
        allowed_tools: Some(vec!["read_file".to_string(), "write_file".to_string()]),
        role: None,
    };
    let encoded_child_context = serde_json::to_value(&child_context).expect("serialize");
    assert!(encoded_child_context.get("role").is_none());
    let decoded_child_context: AgentContextState =
        serde_json::from_value(encoded_child_context).expect("deserialize legacy context");
    assert_eq!(decoded_child_context, child_context);
    let mut child_context_with_role = child_context.clone();
    child_context_with_role.role = Some("writer".to_string());
    assert_roundtrip(child_context_with_role);

    assert_roundtrip(AgentContextState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-root"),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    });

    assert_roundtrip(TurnState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        iteration: 3,
        provider: "openai".to_string(),
        model: "gpt-4.1".to_string(),
        started_at_ms: 1_700_000_000_123,
    });

    assert_roundtrip(WorkspacePolicy {
        ancestor_roots: Arc::from(vec![PathBuf::from("/"), PathBuf::from("/workspace")]),
        base_directory: Some(PathBuf::from("/workspace/session")),
        workspace_root: PathBuf::from("/workspace/project"),
        default_timeout_ms: 30_000,
        max_output_chars: 65_536,
        shell: ShellPolicy {
            load_profile: false,
            load_bashrc: true,
            default_action: ShellAction::Deny,
            execute_policy: vec![ShellRule {
                kind: ShellOperationKind::External,
                target: "/usr/bin/git".to_string(),
                args: Some(vec!["*".to_string()]),
                match_mode: ShellMatch::Glob,
                action: ShellAction::Allow,
            }],
        },
        files: FilePolicy {
            rules: vec![
                FileRule {
                    path: PathBuf::from("notes"),
                    operation: Some(FileOperation::Read),
                    recursive: true,
                    action: FileAction::Allow,
                },
                FileRule {
                    path: PathBuf::from("/etc"),
                    operation: None,
                    recursive: false,
                    action: FileAction::Deny,
                },
            ],
        },
        virtual_files: Default::default(),
    });
}

#[test]
fn session_meta_directory_is_optional_and_legacy_json_decodes() {
    let mut without_directory = sample_meta();
    without_directory.directory = None;
    let without_directory_json =
        serde_json::to_value(&without_directory).expect("session metadata serializes");
    assert!(
        without_directory_json.get("directory").is_none(),
        "an absent directory is omitted"
    );
    assert_eq!(
        serde_json::from_value::<SessionMeta>(without_directory_json.clone())
            .expect("session metadata without a directory deserializes"),
        without_directory
    );

    let mut legacy_json = without_directory_json;
    legacy_json
        .as_object_mut()
        .expect("session metadata is a JSON object")
        .remove("directory");
    assert_eq!(
        serde_json::from_value::<SessionMeta>(legacy_json)
            .expect("legacy session metadata without a directory deserializes"),
        without_directory
    );

    let with_directory = sample_meta();
    let with_directory_json =
        serde_json::to_value(&with_directory).expect("session metadata serializes");
    assert_eq!(with_directory_json["directory"], json!("/workspace/session"));
    assert_eq!(
        serde_json::from_value::<SessionMeta>(with_directory_json)
            .expect("session metadata with a directory deserializes"),
        with_directory
    );
}

#[test]
fn session_meta_main_role_reads_selected_role_name_only() {
    let mut meta = sample_meta();
    assert_eq!(meta.main_role(), None, "no session settings means unroled");

    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!("not-an-object"),
    );
    assert_eq!(meta.main_role(), None);

    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!({"agent_runtime.roles": null}),
    );
    assert_eq!(meta.main_role(), None, "an explicit null selection is unroled");

    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!({"agent_runtime.roles": {"config": {}}}),
    );
    assert_eq!(meta.main_role(), None, "a missing name is unreadable");

    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!({"agent_runtime.roles": {"name": 7}}),
    );
    assert_eq!(meta.main_role(), None, "a non-string name is unreadable");

    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!({"agent_runtime.roles": {"name": "writer", "config": {"scope": "main"}}}),
    );
    let selected = meta.main_role().expect("selected role name is readable");
    assert_eq!(selected, "writer");
    let stored = meta.extra[session_metadata_keys::SESSION_SETTINGS]
        ["agent_runtime.roles"]["name"]
        .as_str()
        .expect("stored name is a string");
    assert!(std::ptr::eq(selected, stored), "main_role borrows the stored name");
}

#[test]
fn workspace_policy_ancestor_roots_are_a_required_root_first_json_array() {
    let policy = WorkspacePolicy {
        ancestor_roots: Arc::from(vec![PathBuf::from("/"), PathBuf::from("/workspace")]),
        base_directory: Some(PathBuf::from("/workspace/session")),
        workspace_root: PathBuf::from("/workspace/project"),
        default_timeout_ms: 1_000,
        max_output_chars: 4_096,
        shell: ShellPolicy::default(),
        files: FilePolicy::default(),
        virtual_files: Default::default(),
    };

    let encoded = serde_json::to_value(&policy).expect("WorkspacePolicy must serialize");
    assert_eq!(encoded["ancestor_roots"], json!(["/", "/workspace"]));
    assert_eq!(encoded["base_directory"], json!("/workspace/session"));
    assert_eq!(encoded["shell"]["default_action"], json!("ask"));
    assert_eq!(encoded["shell"]["load_profile"], json!(true));
    assert_eq!(encoded["shell"]["load_bashrc"], json!(true));
    assert_eq!(encoded["shell"]["execute_policy"], json!([]));
    assert_eq!(encoded["files"]["rules"], json!([]));

    let decoded: WorkspacePolicy =
        serde_json::from_value(encoded).expect("WorkspacePolicy must deserialize");
    assert_eq!(decoded, policy);

    let root_policy = WorkspacePolicy {
        ancestor_roots: Arc::from(Vec::new()),
        base_directory: None,
        workspace_root: PathBuf::from("."),
        default_timeout_ms: 1_000,
        max_output_chars: 4_096,
        shell: ShellPolicy::default(),
        files: FilePolicy::default(),
        virtual_files: Default::default(),
    };
    let root_json = serde_json::to_value(&root_policy).expect("root policy serializes");
    assert_eq!(root_json["ancestor_roots"], json!([]));
    assert!(
        root_json.get("base_directory").is_none(),
        "an absent base directory is omitted"
    );
    assert_eq!(
        serde_json::from_value::<WorkspacePolicy>(root_json).expect("root policy deserializes"),
        root_policy
    );

    let dot_policy = WorkspacePolicy {
        ancestor_roots: Arc::from(vec![PathBuf::from(".")]),
        base_directory: None,
        workspace_root: PathBuf::from("nested/work"),
        default_timeout_ms: 1_000,
        max_output_chars: 4_096,
        shell: ShellPolicy::default(),
        files: FilePolicy::default(),
        virtual_files: Default::default(),
    };
    let dot_json = serde_json::to_value(&dot_policy).expect("dot-root policy serializes");
    assert_eq!(
        dot_json["ancestor_roots"],
        json!(["."]),
        "an explicit `.` boundary must survive serialization"
    );
    assert_eq!(
        serde_json::from_value::<WorkspacePolicy>(dot_json).expect("dot-root policy deserializes"),
        dot_policy
    );

    let mut missing = serde_json::to_value(&policy).expect("WorkspacePolicy serializes");
    missing
        .as_object_mut()
        .expect("WorkspacePolicy is a JSON object")
        .remove("ancestor_roots");
    assert!(
        serde_json::from_value::<WorkspacePolicy>(missing).is_err(),
        "ancestor_roots is required; missing ancestry must not silently default"
    );
}

#[test]
fn file_policy_rules_use_snake_case_defaults_and_reject_unknown_fields() {
    assert_eq!(FilePolicy::default(), FilePolicy { rules: Vec::new() });
    assert_eq!(
        serde_json::from_value::<FilePolicy>(json!({})).expect("missing rules default to empty"),
        FilePolicy::default()
    );
    assert!(
        serde_json::from_value::<FilePolicy>(json!({"rules": [], "extra": true})).is_err(),
        "unknown FilePolicy fields are rejected"
    );

    let defaulted: FileRule = serde_json::from_value(json!({
        "path": "notes",
        "action": "deny"
    }))
    .expect("optional operation and recursive default");
    assert_eq!(defaulted.operation, None);
    assert!(!defaulted.recursive);
    assert_eq!(defaulted.action, FileAction::Deny);
    let encoded = serde_json::to_value(&defaulted).expect("FileRule serializes");
    assert_eq!(
        encoded,
        json!({"path": "notes", "recursive": false, "action": "deny"}),
        "an absent operation is omitted and recursive stays explicit"
    );

    for (operation, text) in [
        (FileOperation::Read, "read"),
        (FileOperation::Write, "write"),
        (FileOperation::Edit, "edit"),
    ] {
        let rule: FileRule = serde_json::from_value(json!({
            "path": "notes",
            "operation": text,
            "recursive": true,
            "action": "ask"
        }))
        .expect("snake_case file operation");
        assert_eq!(rule.operation, Some(operation));
        assert_eq!(rule.action, FileAction::Ask);
        assert_roundtrip(rule);
    }
    for (action, text) in [
        (FileAction::Allow, "allow"),
        (FileAction::Deny, "deny"),
        (FileAction::Ask, "ask"),
    ] {
        assert_eq!(
            serde_json::to_value(action).expect("action serializes"),
            json!(text)
        );
    }
    assert!(
        serde_json::from_value::<FileRule>(json!({
            "path": "notes",
            "action": "allow",
            "unknown": 1
        }))
        .is_err(),
        "unknown FileRule fields are rejected"
    );

    let legacy_policy = json!({
        "ancestor_roots": [],
        "workspace_root": ".",
        "default_timeout_ms": 1_000,
        "max_output_chars": 4_096,
        "shell": {}
    });
    let decoded: WorkspacePolicy =
        serde_json::from_value(legacy_policy).expect("legacy policy without files decodes");
    assert_eq!(decoded.files, FilePolicy::default());
}

#[test]
fn all_event_payloads_roundtrip() {
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-root");
    let turn_id = TurnId::new("turn-1");
    let usage = TokenUsage {
        input_tokens: 100,
        output_tokens: 25,
        measured: TokenMeasurements::default(),
    };

    let turn_metrics = sample_turn_metrics_view();

    let issuer = OperationIdIssuer::new();
    let next_operation_id = || issuer.issue().expect("operation ID must be issued");

    let operation_id = next_operation_id();
    assert_lifecycle_roundtrip(
        SessionCreatedEvent {
            meta: sample_meta(),
            scope_id: scope_id(42),
            operation_id: Some(operation_id.clone()),
        },
        Some(operation_id),
    );
    assert_lifecycle_roundtrip(
        SessionClosedEvent {
            session_id: session_id.clone(),
            reason: "user requested shutdown".to_string(),
            operation_id: None,
        },
        None,
    );
    let operation_id = next_operation_id();
    assert_lifecycle_roundtrip(
        SessionDeletedEvent {
            session_id: session_id.clone(),
            operation_id: Some(operation_id.clone()),
        },
        Some(operation_id),
    );
    assert_lifecycle_roundtrip(
        SessionMetadataUpdatedEvent {
            meta: sample_meta(),
            operation_id: None,
        },
        None,
    );
    let operation_id = next_operation_id();
    assert_lifecycle_roundtrip(
        TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            input: "summarize the repository".to_string(),
            images: Vec::new(),
            source_frontend: "frontend_cli".to_string(),
            source: OperationSource::Internal,
            operation_id: Some(operation_id.clone()),
        },
        Some(operation_id),
    );
    assert_lifecycle_roundtrip(
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            config_version: 7,
            operation_id: None,
        },
        None,
    );
    let operation_id = next_operation_id();
    assert_lifecycle_roundtrip(
        TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            operation_id: Some(operation_id.clone()),
            status: TurnCompletionStatus::Completed,
            final_content: Some("done".to_string()),
            error: None,
            total_usage: usage,
            turn_metrics: Some(turn_metrics.clone()),
        },
        Some(operation_id),
    );
    let injection_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        execution_id: "execution-1".to_string(),
    };
    assert_roundtrip(TurnInjectionUpdatedEvent {
        target: injection_target.clone(),
        id: Some("injection-1".to_string()),
        source_id: Some("tui:1".to_string()),
        status: TurnInjectionStatus::Inserted,
    });
    assert_roundtrip(TurnInjectionUpdatedEvent {
        target: injection_target.clone(),
        id: None,
        source_id: None,
        status: TurnInjectionStatus::Closed,
    });
    assert_roundtrip(UserInjectionCommittedEvent {
        target: injection_target.clone(),
        id: "injection-1".to_string(),
        source_id: "tui:1".to_string(),
        content: "committed user input".to_string(),
    });
    assert_roundtrip(SystemInjectionCommittedEvent {
        target: injection_target,
        id: "injection-2".to_string(),
        source_id: "tui:1".to_string(),
        content: "committed system notice".to_string(),
    });
    assert_lifecycle_roundtrip(
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id: AgentId::new("agent-child"),
            depth: 1,
            context_mode: ContextMode::SharedWorkspace,
            task_summary: "write the changelog".to_string(),
            operation_id: None,
        },
        None,
    );
    let operation_id = next_operation_id();
    assert_lifecycle_roundtrip(
        SubagentCompletedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id: AgentId::new("agent-child"),
            operation_id: Some(operation_id.clone()),
            status: TurnCompletionStatus::Failed,
            output: "tool budget exhausted".to_string(),
            total_usage: usage,
            turn_metrics: Some(turn_metrics),
        },
        Some(operation_id),
    );
    assert_roundtrip(AgentMailboxMessage {
        message_id: MessageId::new("message-1"),
        session_id: session_id.clone(),
        from: agent_id.clone(),
        to: AgentId::new("agent-child"),
        kind: "note".to_string(),
        body: "use the narrow policy".to_string(),
    });
    assert_roundtrip(LlmRequestSentEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4".to_string(),
        message_count: 12,
        tool_count: 3,
    });
    assert_roundtrip(LlmResponseChunkEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        llm_call_id: None,
        turn_id: turn_id.clone(),
        delta: "partial output".to_string(),
    });
    assert_roundtrip(LlmThinkingChunkEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        delta: "considering alternatives".to_string(),
    });
    let mut completed_extra = Map::new();
    completed_extra.insert(
        THINKING_DISPLAY_KEY.to_string(),
        serde_json::to_value(ThinkingDisplay {
            turn_id: turn_id.clone(),
            text: "considered the alternatives".to_string(),
        })
        .expect("serialize thinking display"),
    );
    completed_extra.insert("trace_id".to_string(), json!("trace-1"));
    assert_roundtrip(LlmResponseCompletedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        llm_call_id: None,
        turn_id: turn_id.clone(),
        message: DialogMessage {
            extra: completed_extra,
            ..DialogMessage::assistant("final", Vec::new(), 99)
        },
        finish_reason: FinishReason::Stop,
        usage,
    });
    assert_roundtrip(LlmErrorEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        provider: "openai".to_string(),
        message: "rate limited".to_string(),
        retryable: true,
    });
    assert_roundtrip(ToolBatchRequestedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        batch_id: "batch-1".to_string(),
        calls: vec![sample_call()],
    });
    assert_roundtrip(ToolCallStartedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        call: sample_call(),
    });
    assert_roundtrip(ToolOutputChunkEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        call_id: "call-1".to_string(),
        stream: "stdout".to_string(),
        chunk: "line 1\n".to_string(),
    });
    assert_roundtrip(ToolCallCompletedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        result: sample_result(),
        duration_ms: 12,
        feedback: ToolFeedback::Standard,
    });
    assert_roundtrip(ToolBatchCompletedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        batch_id: "batch-1".to_string(),
        results: vec![sample_result()],
    });
    assert_roundtrip(FrontendOutputDisplayEvent {
        session_id: Some(session_id.clone()),
        content: "hello".to_string(),
        is_stream_chunk: false,
    });
    assert_roundtrip(FrontendPresentationEvent {
        session_id: session_id.clone(),
        presentation: Presentation::popup("{bold}more details{reset}"),
    });
    assert_roundtrip(FrontendOutputDisplayEvent {
        session_id: None,
        content: "startup notice".to_string(),
        is_stream_chunk: true,
    });
    assert_roundtrip(Presentation::message("ready"));
    assert_roundtrip(StatusBarUpdatedEvent {
        session_id: Some(session_id),
        key: Some("branch".to_string()),
    });
    assert_roundtrip(StatusBarUpdatedEvent { session_id: None, key: None });
}
#[test]
fn activity_completion_roundtrips_public_fields_without_internal_session_routing() {
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("operation ID must be issued");
    let event = ActivityCompletedEvent {
        operation_id: operation_id.clone(),
        kind: "session.close".to_string(),
        status: ActivityStatus::Succeeded,
        session_id: Some(SessionId::new("session-private")),
    };

    let encoded = serde_json::to_value(&event).expect("activity event must serialize");
    assert_eq!(
        encoded,
        json!({
            "operation_id": operation_id.as_str(),
            "kind": "session.close",
            "status": "succeeded"
        })
    );
    assert!(encoded.get("session_id").is_none());

    let decoded: ActivityCompletedEvent =
        serde_json::from_value(encoded).expect("activity event must deserialize");
    assert_eq!(decoded.operation_id, operation_id);
    assert_eq!(decoded.kind, "session.close");
    assert_eq!(decoded.status, ActivityStatus::Succeeded);
    assert_eq!(decoded.session_id, None);
}

#[test]
fn llm_response_events_roundtrip_optional_call_identity() {
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-root");
    let turn_id = TurnId::new("turn-1");
    let chunk_none = LlmResponseChunkEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        llm_call_id: None,
        turn_id: turn_id.clone(),
        delta: "partial output".to_string(),
    };
    let chunk_legacy_json = json!({
        "session_id": session_id.clone(),
        "agent_id": agent_id.clone(),
        "turn_id": turn_id.clone(),
        "delta": "partial output",
    });
    assert_eq!(
        serde_json::to_value(&chunk_none).expect("chunk event serializes"),
        chunk_legacy_json
    );
    assert_roundtrip(chunk_none.clone());
    let legacy_chunk: LlmResponseChunkEvent =
        serde_json::from_value(chunk_legacy_json.clone()).expect("legacy chunk deserializes");
    assert_eq!(legacy_chunk, chunk_none);
    assert_eq!(
        serde_json::to_value(legacy_chunk).expect("legacy chunk reserializes"),
        chunk_legacy_json
    );

    let identified_chunk = LlmResponseChunkEvent {
        llm_call_id: Some(17),
        ..chunk_none
    };
    let identified_chunk_json =
        serde_json::to_value(&identified_chunk).expect("identified chunk serializes");
    assert_eq!(identified_chunk_json["llm_call_id"].as_u64(), Some(17));
    assert_roundtrip(identified_chunk);

    let message = DialogMessage::assistant("final output", Vec::new(), 99);
    let usage = TokenUsage {
        input_tokens: 10,
        output_tokens: 2,
        ..TokenUsage::default()
    };
    let completed_none = LlmResponseCompletedEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        llm_call_id: None,
        message: message.clone(),
        finish_reason: FinishReason::Stop,
        usage,
    };
    let completed_legacy_json = json!({
        "session_id": session_id,
        "agent_id": agent_id,
        "turn_id": turn_id,
        "message": message,
        "finish_reason": "stop",
        "usage": usage,
    });
    assert_eq!(
        serde_json::to_value(&completed_none).expect("completed event serializes"),
        completed_legacy_json
    );
    assert_roundtrip(completed_none.clone());
    let legacy_completed: LlmResponseCompletedEvent =
        serde_json::from_value(completed_legacy_json.clone())
            .expect("legacy completed event deserializes");
    assert_eq!(legacy_completed, completed_none);
    assert_eq!(
        serde_json::to_value(legacy_completed).expect("legacy completed event reserializes"),
        completed_legacy_json
    );

    let identified_completed = LlmResponseCompletedEvent {
        llm_call_id: Some(17),
        ..completed_none
    };
    let identified_completed_json =
        serde_json::to_value(&identified_completed).expect("identified completion serializes");
    assert_eq!(identified_completed_json["llm_call_id"].as_u64(), Some(17));
    assert_roundtrip(identified_completed);
}

#[test]
fn completion_events_decode_legacy_payloads_without_turn_metrics() {
    let root_json = json!({
        "session_id": "session-1",
        "agent_id": "agent-root",
        "turn_id": "turn-1",
        "status": "completed",
        "final_content": "done",
        "error": null,
        "total_usage": {"input_tokens": 10, "output_tokens": 2}
    });
    let root: TurnCompletedEvent =
        serde_json::from_value(root_json.clone()).expect("legacy root event deserializes");
    assert_eq!(root.turn_metrics, None);
    assert_eq!(
        serde_json::to_value(root).expect("legacy root event reserializes"),
        root_json
    );

    let child_json = json!({
        "session_id": "session-1",
        "parent_agent_id": "agent-root",
        "child_agent_id": "agent-child",
        "status": "failed",
        "output": "failed",
        "total_usage": {"input_tokens": 4, "output_tokens": 1}
    });
    let child: SubagentCompletedEvent =
        serde_json::from_value(child_json.clone()).expect("legacy child event deserializes");
    assert_eq!(child.turn_metrics, None);
    assert_eq!(
        serde_json::to_value(child).expect("legacy child event reserializes"),
        child_json
    );
}

#[test]
fn empty_extension_slots_are_omitted_and_present_slots_roundtrip() {
    let plain = DialogMessage::user("hello", 1);
    let plain_json = serde_json::to_value(&plain).expect("serialize");
    assert!(plain_json.get("tool_calls").is_none());
    assert!(plain_json.get("tool_call_id").is_none());
    assert!(plain_json.get("extra").is_none());

    let mut extra = Map::new();
    extra.insert("reasoning".to_string(), json!({"trace": [1, 2, 3]}));
    let enriched = DialogMessage {
        extra,
        ..DialogMessage::user("hello", 1)
    };
    let enriched_json = serde_json::to_value(&enriched).expect("serialize");
    assert_eq!(enriched_json["extra"]["reasoning"]["trace"], json!([1, 2, 3]));
    assert_roundtrip(enriched);

    let bare_meta = SessionMeta {
        session_id: SessionId::new("session-2"),
        title: None,
        directory: None,
        created_at_ms: 5,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    };
    let bare_json = serde_json::to_value(&bare_meta).expect("serialize");
    assert!(bare_json.get("tags").is_none());
    assert!(bare_json.get("metadata").is_none());
    assert!(bare_json.get("extra").is_none());
    assert!(bare_json.get("directory").is_none());
    assert_roundtrip(bare_meta);
}

#[test]
fn tool_llm_subagent_and_metrics_dtos_roundtrip() {
    let definition = ToolDefinition {
        name: "execute_command".to_string(),
        description: "Runs one allowlisted command".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "argv".to_string(),
                description: "Command and arguments".to_string(),
                param_type: ParamType::Array,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "cwd".to_string(),
                description: "Working directory".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(json!("/workspace")),
            },
        ],
        raw_json_schema: Some(json!({"type": "object", "additionalProperties": false})),
    };
    assert_roundtrip(definition.clone());

    let definition_json = serde_json::to_value(&definition).expect("serialize");
    assert_eq!(definition_json["parameters"][0]["param_type"], json!("array"));
    assert!(definition_json.get("raw_json_schema").is_some());

    let request = LlmRequest {
        provider: "openai".to_string(),
        model: "gpt-4.1".to_string(),
        system_prompt: Some("be precise".to_string()),
        messages: vec![DialogMessage::user("hi", 1)],
        tools: vec![definition],
        temperature: Some(0.5),
        max_tokens: Some(4096),
        timeout_ms: Some(60_000),
        streaming_timeout_ms: Some(12_000),
        max_retries: Some(3),
        thinking_level: None,
        extra: args(&[("reasoning_effort", json!("medium"))]),
        native_tool_appends: Vec::new(),
    };
    let encoded = serde_json::to_string(&request).expect("serialize");
    let decoded: LlmRequest = serde_json::from_str(&encoded).expect("deserialize");
    assert_eq!(decoded.provider, request.provider);
    assert_eq!(decoded.model, request.model);
    assert_eq!(decoded.system_prompt, request.system_prompt);
    assert_eq!(decoded.messages, request.messages);
    assert_eq!(decoded.tools, request.tools);
    assert_eq!(
        decoded.temperature.map(f32::to_bits),
        request.temperature.map(f32::to_bits)
    );
    assert_eq!(decoded.max_tokens, request.max_tokens);
    assert_eq!(decoded.timeout_ms, request.timeout_ms);
    assert_eq!(
        decoded.streaming_timeout_ms,
        request.streaming_timeout_ms
    );
    assert_eq!(decoded.max_retries, request.max_retries);
    assert_eq!(decoded.extra, request.extra);
    assert_eq!(decoded.thinking_level, request.thinking_level);

    let with_thinking_level = LlmRequest {
        thinking_level: Some(ThinkingLevel::High),
        native_tool_appends: Vec::new(),
        ..request.clone()
    };
    let encoded = serde_json::to_value(&with_thinking_level).expect("serialize");
    assert_eq!(encoded["thinking_level"], json!("high"));
    let decoded: LlmRequest = serde_json::from_value(encoded).expect("deserialize");
    assert_eq!(decoded.thinking_level, Some(ThinkingLevel::High));
    let with_explicit_none = LlmRequest {
        thinking_level: Some(ThinkingLevel::None),
        native_tool_appends: Vec::new(),
        ..request.clone()
    };
    let encoded = serde_json::to_value(&with_explicit_none).expect("serialize explicit none");
    assert_eq!(encoded["thinking_level"], json!("none"));
    let decoded: LlmRequest = serde_json::from_value(encoded).expect("deserialize explicit none");
    assert_eq!(decoded.thinking_level, Some(ThinkingLevel::None));

    assert_roundtrip(LlmResponse {
        message: DialogMessage::assistant("answer", Vec::new(), 2),
        finish_reason: FinishReason::Stop,
        usage: TokenUsage {
            input_tokens: 10,
            output_tokens: 4,
            measured: TokenMeasurements::default(),
        },
        request_output_duration_ns: None,
        extra: args(&[("provider_request_id", json!("req-7"))]),
    });

    let subagent_spec = SubagentSpec {
        name: "writer".to_string(),
        task: "document the protocol crate".to_string(),
        context_mode: ContextMode::SharedWorkspace,
        role: Some("writer".to_string()),
        system_prompt_override: None,
        provider_override: Some("anthropic".to_string()),
        model_override: None,
        thinking_level: Some(ThinkingLevel::High),
        allowed_tools: Some(vec!["read_file".to_string()]),
        max_iterations: Some(12),
        timeout_ms: Some(90_000),
        extra: args(&[("quota_class", json!("background"))]),
    };
    let encoded_subagent_spec = serde_json::to_value(&subagent_spec).expect("serialize");
    assert_eq!(encoded_subagent_spec["name"], json!("writer"));
    assert_eq!(encoded_subagent_spec["role"], json!("writer"));
    assert_eq!(encoded_subagent_spec["thinking_level"], json!("high"));
    assert_roundtrip(subagent_spec.clone());
    assert!(
        encoded_subagent_spec.get("resume_agent_id").is_none(),
        "the retired resume target is absent from the create-only spec"
    );
    let legacy_subagent_spec: SubagentSpec =
        serde_json::from_value(encoded_subagent_spec.clone())
            .expect("create-only spec round-trips without a resume target");
    assert_eq!(legacy_subagent_spec, subagent_spec);

    assert_roundtrip(SubagentResume {
        agent_id: AgentId::new("agent-child"),
        task: Some("continue".to_string()),
        allow_builtin: true,
        allow_custom: false,
    });
    assert_roundtrip(SubagentResume {
        agent_id: AgentId::new("agent-child"),
        task: None,
        allow_builtin: false,
        allow_custom: false,
    });

    assert_roundtrip(ChildConversation {
        child_agent_id: AgentId::new("agent-child"),
        parent_agent_id: AgentId::new("agent-parent"),
        role: Some("writer".to_string()),
        title: None,
        context_mode: ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
    });

    let subagent_spec_without_role_and_thinking = SubagentSpec {
        role: None,
        thinking_level: None,
        ..subagent_spec
    };
    let encoded_subagent_spec_without_role_and_thinking =
        serde_json::to_value(&subagent_spec_without_role_and_thinking).expect("serialize");
    assert!(encoded_subagent_spec_without_role_and_thinking
        .get("role")
        .is_none());
    assert!(encoded_subagent_spec_without_role_and_thinking
        .get("thinking_level")
        .is_none());
    let decoded_subagent_spec: SubagentSpec =
        serde_json::from_value(encoded_subagent_spec_without_role_and_thinking)
            .expect("deserialize spec without role or thinking level");
    assert_eq!(decoded_subagent_spec, subagent_spec_without_role_and_thinking);

    assert_roundtrip(AgentRoleInfo {
        name: "writer".to_string(),
        description: "Produces concise documentation".to_string(),
    });

    assert_roundtrip(SubagentResult {
        child_agent_id: AgentId::new("agent-child"),
        status: TurnCompletionStatus::ShortCircuited,
        output: "handled by hook".to_string(),
        total_usage: TokenUsage::default(),
    });

    assert_roundtrip(AgentMetrics {
        total_turns: 4,
        total_input_tokens: 1_000,
        total_output_tokens: 250,
        total_tool_calls: 9,
        failed_tool_calls: 1,
        total_subagents_spawned: 2,
        config_reloads_succeeded: 3,
        config_reloads_failed: 1,
    });
}

#[test]
fn child_titles_are_optional_and_legacy_wire_compatible() {
    let legacy_child_wire = json!({
        "child_agent_id": "agent-child",
        "parent_agent_id": "agent-parent",
        "role": "writer",
        "context_mode": "forked_snapshot"
    });
    let legacy_child: ChildConversation = serde_json::from_value(legacy_child_wire.clone())
        .expect("legacy child registration without a title must deserialize");
    assert_eq!(legacy_child.title, None);
    assert_eq!(legacy_child.created_at, None);
    assert_eq!(legacy_child.resumed_at, None);
    assert_eq!(
        serde_json::to_value(&legacy_child).expect("serialize legacy child registration"),
        legacy_child_wire
    );

    let titled_child = ChildConversation {
        title: Some("Writer".to_string()),
        ..legacy_child
    };
    let populated_child_wire = json!({
        "child_agent_id": "agent-child",
        "parent_agent_id": "agent-parent",
        "role": "writer",
        "title": "Writer",
        "context_mode": "forked_snapshot"
    });
    assert_eq!(
        serde_json::to_value(&titled_child).expect("serialize titled child registration"),
        populated_child_wire
    );
    assert_eq!(
        serde_json::from_value::<ChildConversation>(populated_child_wire)
            .expect("deserialize titled child registration"),
        titled_child
    );

    let legacy_summary_wire = json!({
        "child_agent_id": "agent-child",
        "parent_agent_id": "agent-parent",
        "role": "writer",
        "context_mode": "forked_snapshot",
        "running": true,
        "task_summary": "Draft a concise report"
    });
    let legacy_summary: SubagentSummary = serde_json::from_value(legacy_summary_wire.clone())
        .expect("legacy subagent summary without a title must deserialize");
    assert_eq!(legacy_summary.title, None);
    assert_eq!(legacy_summary.created_at, None);
    assert_eq!(legacy_summary.resumed_at, None);
    assert_eq!(legacy_summary.failed, None);
    assert_eq!(legacy_summary.retryable, None);
    assert_eq!(
        serde_json::to_value(&legacy_summary).expect("serialize legacy subagent summary"),
        legacy_summary_wire
    );

    let titled_summary = SubagentSummary {
        title: Some("Writer".to_string()),
        ..legacy_summary.clone()
    };
    let populated_summary_wire = json!({
        "child_agent_id": "agent-child",
        "parent_agent_id": "agent-parent",
        "role": "writer",
        "title": "Writer",
        "context_mode": "forked_snapshot",
        "running": true,
        "task_summary": "Draft a concise report"
    });
    assert_eq!(
        serde_json::to_value(&titled_summary).expect("serialize titled subagent summary"),
        populated_summary_wire
    );
    assert_eq!(
        serde_json::from_value::<SubagentSummary>(populated_summary_wire)
            .expect("deserialize titled subagent summary"),
        titled_summary
    );
    let created_at = 1_700_000_000_123;
    let resumed_at = 1_700_000_000_456;
    let timestamped_child = ChildConversation {
        created_at: Some(created_at),
        resumed_at: Some(resumed_at),
        ..titled_child
    };
    let timestamped_child_wire =
        serde_json::to_value(&timestamped_child).expect("serialize timestamped child");
    assert_eq!(timestamped_child_wire["created_at"], json!(created_at));
    assert_eq!(timestamped_child_wire["resumed_at"], json!(resumed_at));
    assert_eq!(
        serde_json::from_value::<ChildConversation>(timestamped_child_wire)
            .expect("deserialize timestamped child"),
        timestamped_child
    );

    let timestamped_summary = SubagentSummary {
        created_at: Some(created_at),
        resumed_at: Some(resumed_at),
        ..titled_summary
    };
    let timestamped_summary_wire =
        serde_json::to_value(&timestamped_summary).expect("serialize timestamped summary");
    assert_eq!(timestamped_summary_wire["created_at"], json!(created_at));
    assert_eq!(timestamped_summary_wire["resumed_at"], json!(resumed_at));
    assert_eq!(
        serde_json::from_value::<SubagentSummary>(timestamped_summary_wire)
            .expect("deserialize timestamped summary"),
        timestamped_summary
    );

    let outcome_summary = SubagentSummary {
        failed: Some(true),
        retryable: Some(false),
        ..legacy_summary
    };
    let outcome_summary_wire =
        serde_json::to_value(&outcome_summary).expect("serialize outcome summary");
    assert_eq!(outcome_summary_wire["failed"], json!(true));
    assert_eq!(outcome_summary_wire["retryable"], json!(false));
    assert_eq!(
        serde_json::from_value::<SubagentSummary>(outcome_summary_wire)
            .expect("deserialize outcome summary"),
        outcome_summary
    );
}


#[test]
fn llm_response_request_output_timing_is_optional_and_positive() {
    let response = LlmResponse {
        message: DialogMessage::assistant("answer", Vec::new(), 1),
        finish_reason: FinishReason::Stop,
        usage: TokenUsage {
            input_tokens: 560,
            output_tokens: 120,
            measured: TokenMeasurements {
                input_tokens: Some(560),
                output_tokens: Some(120),
                ..TokenMeasurements::default()
            },
        },
        request_output_duration_ns: Some(
            NonZeroU64::new(2_500_000_000).expect("positive buffered request duration"),
        ),
        extra: Map::new(),
    };
    let encoded = serde_json::to_value(&response).expect("serialize measured response");
    assert_eq!(encoded["request_output_duration_ns"], json!(2_500_000_000u64));
    assert!(encoded.get("stream_output_duration_ns").is_none());
    let decoded = serde_json::from_value::<LlmResponse>(encoded.clone())
        .expect("deserialize measured response");
    assert_eq!(decoded, response);

    let without_timing = LlmResponse {
        request_output_duration_ns: None,
        ..response.clone()
    };
    let encoded_without_timing =
        serde_json::to_value(&without_timing).expect("serialize untimed response");
    assert!(encoded_without_timing
        .get("request_output_duration_ns")
        .is_none());
    let decoded_without_timing = serde_json::from_value::<LlmResponse>(encoded_without_timing)
        .expect("deserialize response without timing");
    assert_eq!(decoded_without_timing.request_output_duration_ns, None);

    let mut legacy_shape = encoded;
    let legacy_object = legacy_shape
        .as_object_mut()
        .expect("response serializes as an object");
    legacy_object.remove("request_output_duration_ns");
    legacy_object.insert("stream_output_duration_ns".to_string(), json!(1));
    let legacy: LlmResponse =
        serde_json::from_value(legacy_shape).expect("old response shape remains readable");
    assert_eq!(legacy.request_output_duration_ns, None);
    let encoded_legacy = serde_json::to_value(legacy).expect("serialize legacy response");
    assert!(encoded_legacy.get("request_output_duration_ns").is_none());
    assert!(encoded_legacy.get("stream_output_duration_ns").is_none());

    let mut zero_duration = serde_json::to_value(&response).expect("serialize measured response");
    zero_duration["request_output_duration_ns"] = json!(0);
    assert!(serde_json::from_value::<LlmResponse>(zero_duration).is_err());
}


#[test]
fn llm_request_timeout_and_retry_overrides_roundtrip_as_options() {
    let base = LlmRequest {
        provider: "stub".to_string(),
        model: "stub-1".to_string(),
        system_prompt: None,
        messages: Vec::new(),
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms: None,
        streaming_timeout_ms: None,
        max_retries: None,
        thinking_level: None,
        extra: Map::new(),
        native_tool_appends: Vec::new(),
    };

    let encoded = serde_json::to_value(&base).expect("LlmRequest must serialize");
    assert!(encoded.get("thinking_level").is_none());
    assert!(encoded.get("streaming_timeout_ms").is_none());
    assert!(encoded["timeout_ms"].is_null());
    assert!(encoded["max_retries"].is_null());
    let decoded: LlmRequest = serde_json::from_value(encoded).expect("LlmRequest must deserialize");
    assert_eq!(
        decoded.timeout_ms, None,
        "None must represent the provider default"
    );
    assert_eq!(
        decoded.max_retries, None,
        "None must represent the provider default"
    );
    let mut missing_streaming = serde_json::to_value(&base).expect("serialize request");
    assert!(missing_streaming.get("streaming_timeout_ms").is_none());
    assert_eq!(
        serde_json::from_value::<LlmRequest>(missing_streaming.clone())
            .expect("legacy request without streaming timeout remains readable")
            .streaming_timeout_ms,
        None
    );
    missing_streaming["streaming_timeout_ms"] = json!(0);
    assert_eq!(
        serde_json::from_value::<LlmRequest>(missing_streaming)
            .expect("explicit zero streaming timeout deserializes")
            .streaming_timeout_ms,
        Some(0)
    );

    let disabled = LlmRequest {
        timeout_ms: Some(0),
        streaming_timeout_ms: Some(0),
        max_retries: Some(0),
        native_tool_appends: Vec::new(),
        ..base.clone()
    };
    let encoded = serde_json::to_value(&disabled).expect("LlmRequest must serialize");
    assert_eq!(encoded["timeout_ms"].as_u64(), Some(0));
    assert_eq!(encoded["streaming_timeout_ms"].as_u64(), Some(0));
    assert_eq!(encoded["max_retries"].as_u64(), Some(0));
    let decoded: LlmRequest = serde_json::from_value(encoded).expect("LlmRequest must deserialize");
    assert_eq!(
        decoded.timeout_ms,
        Some(0),
        "Some(0) must survive as an explicit disable"
    );
    assert_eq!(
        decoded.streaming_timeout_ms,
        Some(0),
        "Some(0) must survive as an explicit disable"
    );
    assert_eq!(
        decoded.max_retries,
        Some(0),
        "Some(0) must survive as an explicit disable"
    );

    let explicit = LlmRequest {
        timeout_ms: Some(30_000),
        streaming_timeout_ms: Some(12_000),
        max_retries: Some(5),
        native_tool_appends: Vec::new(),
        ..base
    };
    let encoded = serde_json::to_value(&explicit).expect("LlmRequest must serialize");
    assert_eq!(encoded["timeout_ms"].as_u64(), Some(30_000));
    assert_eq!(encoded["streaming_timeout_ms"].as_u64(), Some(12_000));
    assert_eq!(encoded["max_retries"].as_u64(), Some(5));
    let decoded: LlmRequest = serde_json::from_value(encoded).expect("LlmRequest must deserialize");
    assert_eq!(decoded.timeout_ms, Some(30_000));
    assert_eq!(decoded.streaming_timeout_ms, Some(12_000));
    assert_eq!(decoded.max_retries, Some(5));
}

#[test]
fn token_usage_keeps_legacy_shape_and_measured_zero() {
    let legacy: TokenUsage = serde_json::from_value(json!({
        "input_tokens": 12,
        "output_tokens": 3,
    }))
    .expect("legacy token usage without measurements remains readable");
    assert_eq!(legacy.measured, TokenMeasurements::default());

    let encoded = serde_json::to_value(TokenUsage::default()).expect("serialize default usage");
    assert!(encoded.get("measured").is_none());

    let measured = TokenUsage {
        input_tokens: 0,
        output_tokens: 0,
        measured: TokenMeasurements {
            input_tokens: Some(0),
            output_tokens: None,
            cache_read_input_tokens: None,
            cache_write_input_tokens: Some(0),
        },
    };
    let encoded = serde_json::to_value(measured).expect("serialize measured usage");
    assert_eq!(encoded["measured"]["input_tokens"], json!(0));
    assert_eq!(encoded["measured"]["cache_write_input_tokens"], json!(0));
    assert_eq!(
        serde_json::from_value::<TokenUsage>(encoded).expect("deserialize measured usage"),
        measured
    );

    let empty_measurements: TokenMeasurements =
        serde_json::from_value(json!({})).expect("missing optional dimensions default to unknown");
    assert_eq!(empty_measurements, TokenMeasurements::default());
}

#[test]
fn turn_metrics_track_partial_coverage_and_measured_zero() {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: None,
        output_tokens: Some(0),
        cache_read_input_tokens: None,
        cache_write_input_tokens: None,
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(7),
        output_tokens: None,
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: None,
    });

    assert_eq!(totals.completed_responses, 2);
    assert_eq!(
        totals.input_tokens,
        TurnMetricCount {
            known_sum: 7,
            reported_responses: 1,
            overflowed: false,
        }
    );
    assert_eq!(
        totals.output_tokens,
        TurnMetricCount {
            known_sum: 0,
            reported_responses: 1,
            overflowed: false,
        }
    );
    assert_eq!(totals.cache_read_input_tokens.known_sum, 2);
    assert_eq!(totals.cache_read_input_tokens.reported_responses, 1);
    assert_eq!(totals.cache_write_input_tokens.reported_responses, 0);
}

#[test]
fn turn_metrics_derive_uncached_input_per_response() {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(10),
        output_tokens: Some(2),
        cache_read_input_tokens: Some(3),
        cache_write_input_tokens: Some(4),
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(0),
        output_tokens: Some(0),
        cache_read_input_tokens: Some(0),
        cache_write_input_tokens: Some(8),
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: None,
        output_tokens: Some(3),
        cache_read_input_tokens: Some(1),
        cache_write_input_tokens: Some(5),
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(100),
        output_tokens: None,
        cache_read_input_tokens: None,
        cache_write_input_tokens: Some(7),
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(1),
        output_tokens: Some(9),
        cache_read_input_tokens: Some(4),
        cache_write_input_tokens: Some(6),
    });

    assert_eq!(totals.completed_responses, 5);
    assert_eq!(totals.input_tokens, metric_count(111, 4, false));
    assert_eq!(totals.output_tokens, metric_count(14, 4, false));
    assert_eq!(totals.cache_read_input_tokens, metric_count(8, 4, false));
    assert_eq!(totals.cache_write_input_tokens, metric_count(30, 5, false));
    assert_eq!(totals.uncached_input_tokens, metric_count(7, 2, false));
}

#[test]
fn turn_metrics_uncached_input_serde_is_additive_and_preserves_measured_zero() {
    let old_shape: TurnMetricsTotals = serde_json::from_value(json!({
        "completed_responses": 2,
        "tool_successes": 0,
        "tool_failures": 0,
        "input_tokens": metric_count(13, 2, false),
        "output_tokens": metric_count(0, 2, false),
        "cache_read_input_tokens": metric_count(4, 2, false),
        "cache_write_input_tokens": metric_count(0, 2, false),
    }))
    .expect("legacy totals without uncached input count remain readable");
    assert_eq!(old_shape.uncached_input_tokens, TurnMetricCount::default());
    let encoded_old_shape = serde_json::to_value(old_shape)
        .expect("serialize legacy totals without inferring uncached input");
    assert!(encoded_old_shape.get("uncached_input_tokens").is_none());

    let measured_zero = TurnMetricsTotals {
        uncached_input_tokens: metric_count(0, 1, false),
        ..TurnMetricsTotals::default()
    };
    let encoded_zero = serde_json::to_value(measured_zero).expect("serialize measured zero");
    assert_eq!(
        encoded_zero["uncached_input_tokens"]["known_sum"],
        json!(0)
    );
    assert_eq!(
        serde_json::from_value::<TurnMetricsTotals>(encoded_zero)
            .expect("deserialize measured zero"),
        measured_zero
    );

    let reported = TurnMetricsTotals {
        uncached_input_tokens: metric_count(7, 2, true),
        ..TurnMetricsTotals::default()
    };
    let encoded_reported = serde_json::to_value(reported).expect("serialize reported count");
    assert_eq!(
        serde_json::from_value::<TurnMetricsTotals>(encoded_reported)
            .expect("deserialize reported count"),
        reported
    );
}


#[test]
fn turn_metrics_saturate_token_sums_and_mark_overflow() {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(u64::MAX),
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(1),
        ..TokenMeasurements::default()
    });

    assert_eq!(totals.input_tokens.known_sum, u64::MAX);
    assert_eq!(totals.input_tokens.reported_responses, 2);
    assert!(totals.input_tokens.overflowed);
}

#[test]
fn turn_metrics_pair_distinct_successful_request_outputs() {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            input_tokens: Some(10),
            output_tokens: Some(2),
            cache_read_input_tokens: Some(3),
            cache_write_input_tokens: None,
        },
        Some(NonZeroU64::new(250_000_000).expect("positive request duration")),
    );
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            input_tokens: Some(4),
            output_tokens: Some(5),
            cache_read_input_tokens: Some(1),
            cache_write_input_tokens: None,
        },
        Some(NonZeroU64::new(750_000_000).expect("positive request duration")),
    );

    assert_eq!(
        totals.request_output,
        Some(TurnRequestOutputMetrics {
            output_tokens: 7,
            duration_ns: 1_000_000_000,
            reported_responses: 2,
            overflowed: false,
        })
    );
    assert_eq!(totals.stream_output, None);
    assert_eq!(totals.completed_responses, 2);
    assert_eq!(totals.output_tokens, metric_count(7, 2, false));
    assert_eq!(totals.uncached_input_tokens, metric_count(10, 2, false));
    assert_eq!(
        TurnMetricsView::from(turn_metrics_record(totals)).total_tokens,
        Some(21)
    );
}

#[test]
fn turn_metrics_do_not_pair_request_output_without_positive_complete_measurements() {
    let duration = Some(NonZeroU64::new(5).expect("positive duration"));
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            output_tokens: Some(0),
            ..TokenMeasurements::default()
        },
        duration,
    );
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            output_tokens: Some(4),
            ..TokenMeasurements::default()
        },
        None,
    );
    totals.observe_provider_with_request_output(TokenMeasurements::default(), duration);
    totals.observe_provider(TokenMeasurements {
        output_tokens: Some(2),
        ..TokenMeasurements::default()
    });

    assert_eq!(totals.completed_responses, 4);
    assert_eq!(totals.output_tokens, metric_count(6, 3, false));
    assert_eq!(totals.request_output, None);
    assert_eq!(totals.stream_output, None);
}

#[test]
fn turn_metrics_request_output_pair_sums_saturate_and_mark_overflow() {
    let initial = TurnRequestOutputMetrics {
        output_tokens: u64::MAX,
        duration_ns: u64::MAX,
        reported_responses: u64::MAX,
        overflowed: false,
    };
    let mut totals = TurnMetricsTotals {
        request_output: Some(initial),
        ..TurnMetricsTotals::default()
    };
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            output_tokens: Some(1),
            ..TokenMeasurements::default()
        },
        Some(NonZeroU64::new(1).expect("positive duration")),
    );
    assert_eq!(
        totals.request_output,
        Some(TurnRequestOutputMetrics {
            output_tokens: u64::MAX,
            duration_ns: u64::MAX,
            reported_responses: u64::MAX,
            overflowed: true,
        })
    );
}

#[test]
fn turn_metrics_legacy_stream_output_merges_as_raw_summary_data() {
    let initial = TurnStreamOutputMetrics {
        output_tokens: u64::MAX,
        duration_ns: u64::MAX,
        reported_responses: u64::MAX,
        overflowed: false,
    };
    let root = TurnMetricsRecord {
        totals: TurnMetricsTotals {
            stream_output: Some(initial),
            ..TurnMetricsTotals::default()
        },
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let child = TurnMetricsRecord {
        record_id: "child".to_string(),
        parent_record_id: Some("root".to_string()),
        totals: TurnMetricsTotals {
            stream_output: Some(TurnStreamOutputMetrics {
                output_tokens: 1,
                duration_ns: 1,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let mut summary = TurnMetricsSummary::default();
    summary.push(&root);
    summary.push(&child);
    assert_eq!(
        summary.totals.stream_output,
        Some(TurnStreamOutputMetrics {
            output_tokens: u64::MAX,
            duration_ns: u64::MAX,
            reported_responses: u64::MAX,
            overflowed: true,
        })
    );
    assert_eq!(summary.totals.request_output, None);
}

#[test]
fn turn_metrics_summary_merges_request_output_across_legacy_unreported_and_child_records() {
    let legacy_totals: TurnMetricsTotals = serde_json::from_value(json!({
        "completed_responses": 1,
        "tool_successes": 0,
        "tool_failures": 0,
        "input_tokens": metric_count(3, 1, false),
        "output_tokens": metric_count(1, 1, false),
        "cache_read_input_tokens": metric_count(0, 1, false),
        "cache_write_input_tokens": metric_count(0, 1, false),
        "stream_output": {
            "output_tokens": 1_000_000,
            "duration_ns": 1,
            "reported_responses": 1,
            "overflowed": false
        }
    }))
    .expect("legacy totals without request output remain readable");
    assert_eq!(legacy_totals.request_output, None);
    let unreported_totals = {
        let mut totals = TurnMetricsTotals::default();
        totals.observe_provider(TokenMeasurements {
            output_tokens: Some(2),
            ..TokenMeasurements::default()
        });
        totals
    };
    let measured_root_totals = {
        let mut totals = TurnMetricsTotals::default();
        totals.observe_provider_with_request_output(
            TokenMeasurements {
                output_tokens: Some(3),
                ..TokenMeasurements::default()
            },
            Some(NonZeroU64::new(4_000_000_000).expect("positive request duration")),
        );
        totals
    };
    let unreported_child_totals = {
        let mut totals = TurnMetricsTotals::default();
        totals.observe_provider(TokenMeasurements {
            output_tokens: Some(6),
            ..TokenMeasurements::default()
        });
        totals
    };
    let measured_child_totals = {
        let mut totals = TurnMetricsTotals::default();
        totals.observe_provider_with_request_output(
            TokenMeasurements {
                output_tokens: Some(5),
                ..TokenMeasurements::default()
            },
            Some(NonZeroU64::new(8_000_000_000).expect("positive request duration")),
        );
        totals
    };
    let record = |record_id: &str, parent_record_id: Option<&str>, totals| TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: AgentId::new("agent"),
        turn_id: TurnId::new(record_id),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 0,
        duration_ms: 0,
        totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let old_root = record("old-root", None, legacy_totals);
    let unreported_root = record("unreported-root", None, unreported_totals);
    let measured_root = record("measured-root", None, measured_root_totals);
    let unreported_child = record("unreported-child", Some("old-root"), unreported_child_totals);
    let measured_child = record("measured-child", Some("old-root"), measured_child_totals);
    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    summary.push(&old_root);
    summary.push(&unreported_root);
    summary.push(&measured_root);
    summary.push(&unreported_child);
    summary.push(&measured_child);

    assert_eq!(summary.root_turns, 3);
    assert_eq!(summary.subagent_turns, 2);
    assert_eq!(summary.totals.completed_responses, 5);
    assert_eq!(
        summary.totals.request_output,
        Some(TurnRequestOutputMetrics {
            output_tokens: 8,
            duration_ns: 12_000_000_000,
            reported_responses: 2,
            overflowed: false,
        })
    );
    assert_eq!(
        summary.totals.stream_output,
        Some(TurnStreamOutputMetrics {
            output_tokens: 1_000_000,
            duration_ns: 1,
            reported_responses: 1,
            overflowed: false,
        })
    );
    let aggregate_view = TurnMetricsView::from(turn_metrics_record(summary.totals));
    assert_eq!(
        project_turn_status_value(
            &aggregate_view,
            "turn_estimated_output_tokens_per_second"
        ),
        None,
        "legacy and unmeasured responses leave paired request coverage incomplete"
    );
    assert_eq!(
        summary.subagent_totals.unwrap().request_output,
        Some(TurnRequestOutputMetrics {
            output_tokens: 5,
            duration_ns: 8_000_000_000,
            reported_responses: 1,
            overflowed: false,
        })
    );
    assert_roundtrip(summary);
}

#[test]
fn turn_metrics_views_flatten_records_and_derive_only_exact_totals() {
    let fully_measured = TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: metric_count(10, 2, false),
        output_tokens: metric_count(3, 2, false),
        cache_read_input_tokens: metric_count(8, 2, false),
        cache_write_input_tokens: metric_count(9, 2, false),
        ..TurnMetricsTotals::default()
    };
    let view = TurnMetricsView::from(turn_metrics_record(fully_measured));
    assert_eq!(view.total_tokens, Some(13), "cache input subsets are not added");
    let encoded = serde_json::to_value(&view).expect("serialize flattened metrics view");
    assert!(encoded.get("record").is_none());
    assert_eq!(encoded["record_id"], json!("record-1"));
    assert_eq!(encoded["total_tokens"], json!(13));
    assert_eq!(
        encoded["totals"]["cache_read_input_tokens"]["known_sum"],
        json!(8)
    );
    assert_roundtrip(view.clone());

    let mut child_record = turn_metrics_record(fully_measured);
    child_record.record_id = "child-1".to_string();
    child_record.parent_record_id = Some("record-1".to_string());
    let page = TurnMetricsPage {
        records: vec![view, TurnMetricsView::from(child_record)],
        next_cursor: Some("child-1".to_string()),
    };
    assert_roundtrip(page);
    assert_eq!(TURN_METRICS_PAGE_DEFAULT_LIMIT, 32);
    assert_eq!(TURN_METRICS_PAGE_MAX_LIMIT, 64);

    let measured_zero = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(0, 1, false),
        output_tokens: metric_count(0, 1, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(measured_zero.total_tokens, Some(0));

    let unknown = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(unknown.total_tokens, None);
    assert!(serde_json::to_value(unknown)
        .expect("serialize unknown total")
        .get("total_tokens")
        .is_none());

    let no_responses = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals::default()));
    assert_eq!(no_responses.total_tokens, None);

    let partial = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: metric_count(10, 1, false),
        output_tokens: metric_count(3, 2, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(partial.total_tokens, None);

    let partial_output = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: metric_count(10, 2, false),
        output_tokens: metric_count(3, 1, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(partial_output.total_tokens, None);

    let overflowed = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(10, 1, true),
        output_tokens: metric_count(3, 1, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(overflowed.total_tokens, None);

    let overflowed_output = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(10, 1, false),
        output_tokens: metric_count(3, 1, true),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(overflowed_output.total_tokens, None);

    let saturated = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: u64::MAX,
        input_tokens: metric_count(0, u64::MAX, false),
        output_tokens: metric_count(0, u64::MAX, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(saturated.total_tokens, None);

    let sum_overflow = TurnMetricsView::from(turn_metrics_record(TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(u64::MAX, 1, false),
        output_tokens: metric_count(1, 1, false),
        ..TurnMetricsTotals::default()
    }));
    assert_eq!(sum_overflow.total_tokens, None);
}

#[test]
fn turn_metrics_summary_preserves_unknown_and_known_zero_subagent_totals() {
    let legacy = serde_json::to_value(TurnMetricsSummary::default())
        .expect("serialize legacy-compatible summary");
    assert!(legacy.get("subagent_totals").is_none());
    let mut legacy: TurnMetricsSummary =
        serde_json::from_value(legacy).expect("deserialize summary without subagent totals");
    assert_eq!(legacy.subagent_totals, None);

    let child = TurnMetricsRecord {
        record_id: "child".to_string(),
        parent_record_id: Some("root".to_string()),
        agent_id: AgentId::new("agent-child"),
        turn_id: TurnId::new("turn-child"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 0,
        duration_ms: 0,
        totals: TurnMetricsTotals::default(),
        response_ledger: false,
        intervals: Vec::new(),
    };
    legacy.push(&child);
    assert_eq!(legacy.subagent_totals, None);

    let known_zero = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    let encoded = serde_json::to_value(&known_zero).expect("serialize known-zero summary");
    assert_eq!(encoded["subagent_totals"]["completed_responses"], json!(0));
    assert_eq!(
        serde_json::from_value::<TurnMetricsSummary>(encoded)
            .expect("deserialize known-zero summary"),
        known_zero
    );
}

#[test]
fn turn_metrics_summary_merges_nested_subagents_with_partial_overflow() {
    let mut child_totals = TurnMetricsTotals::default();
    child_totals.observe_provider(TokenMeasurements {
        input_tokens: Some(u64::MAX),
        ..TokenMeasurements::default()
    });
    let child = TurnMetricsRecord {
        record_id: "child".to_string(),
        parent_record_id: Some("root".to_string()),
        agent_id: AgentId::new("agent-child"),
        turn_id: TurnId::new("turn-child"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 0,
        duration_ms: 0,
        totals: child_totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let mut nested_totals = TurnMetricsTotals::default();
    nested_totals.observe_provider(TokenMeasurements {
        input_tokens: Some(1),
        output_tokens: Some(0),
        ..TokenMeasurements::default()
    });
    let nested = TurnMetricsRecord {
        record_id: "nested".to_string(),
        parent_record_id: Some("child".to_string()),
        agent_id: AgentId::new("agent-nested"),
        turn_id: TurnId::new("turn-nested"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 0,
        duration_ms: 0,
        totals: nested_totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    summary.push(&child);
    summary.push(&nested);

    assert_eq!(summary.subagent_turns, 2);
    let subagent_totals = summary.subagent_totals.expect("fresh aggregate stays known");
    assert_eq!(subagent_totals.completed_responses, 2);
    assert_eq!(subagent_totals.input_tokens.known_sum, u64::MAX);
    assert_eq!(subagent_totals.input_tokens.reported_responses, 2);
    assert!(subagent_totals.input_tokens.overflowed);
    assert_eq!(subagent_totals.output_tokens.known_sum, 0);
    assert_eq!(subagent_totals.output_tokens.reported_responses, 1);
    assert_eq!(summary.totals, subagent_totals);

}

#[test]
fn turn_metrics_summary_merges_children_and_tracks_last_root_in_append_order() {
    let mut root_totals = TurnMetricsTotals::default();
    root_totals.observe_provider(TokenMeasurements {
        cache_read_input_tokens: Some(1),
        input_tokens: Some(2),
        ..TokenMeasurements::default()
    });
    root_totals.tool_successes = 1;
    let root = TurnMetricsRecord {
        record_id: "root-1".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 50,
        duration_ms: 10,
        totals: root_totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let mut child_totals = TurnMetricsTotals::default();
    child_totals.observe_provider(TokenMeasurements {
        cache_read_input_tokens: Some(2),
        input_tokens: Some(3),
        ..TokenMeasurements::default()
    });
    child_totals.tool_failures = 1;
    let child = TurnMetricsRecord {
        record_id: "child-1".to_string(),
        parent_record_id: Some("root-1".to_string()),
        agent_id: AgentId::new("agent-child"),
        turn_id: TurnId::new("turn-child"),
        status: TurnCompletionStatus::Failed,
        completed_at_ms: 60,
        duration_ms: 20,
        totals: child_totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let mut later_root_totals = TurnMetricsTotals::default();
    later_root_totals.observe_provider(TokenMeasurements {
        cache_read_input_tokens: Some(3),
        input_tokens: Some(5),
        ..TokenMeasurements::default()
    });
    later_root_totals.tool_successes = 2;
    let later_root = TurnMetricsRecord {
        record_id: "root-2".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-2"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 40,
        duration_ms: 30,
        totals: later_root_totals,
        response_ledger: false,
        intervals: Vec::new(),
    };

    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    summary.push(&root);
    summary.push(&child);
    summary.push(&later_root);

    assert_eq!(summary.root_turns, 2);
    assert_eq!(summary.subagent_turns, 1);
    assert_eq!(summary.totals.completed_responses, 3);
    assert_eq!(summary.totals.tool_successes, 3);
    assert_eq!(summary.totals.tool_failures, 1);
    assert_eq!(summary.totals.input_tokens.known_sum, 10);
    assert_eq!(summary.totals.input_tokens.reported_responses, 3);
    assert_eq!(
        summary.totals.uncached_input_tokens,
        metric_count(4, 3, false)
    );
    assert_eq!(
        summary.subagent_totals.unwrap().uncached_input_tokens,
        metric_count(1, 1, false)
    );
    assert_eq!(
        summary
            .last_root_turn
            .as_ref()
            .unwrap()
            .totals
            .uncached_input_tokens,
        metric_count(2, 1, false)
    );
    assert_roundtrip(summary);
}

#[test]
fn turn_metrics_request_output_serde_is_additive_and_legacy_stream_output_stays_raw() {
    let old_shape: TurnMetricsTotals = serde_json::from_value(json!({
        "completed_responses": 1,
        "tool_successes": 0,
        "tool_failures": 0,
        "input_tokens": metric_count(4, 1, false),
        "output_tokens": metric_count(2, 1, false),
        "cache_read_input_tokens": metric_count(1, 1, false),
        "cache_write_input_tokens": metric_count(0, 1, false),
        "stream_output": {
            "output_tokens": 1_000_000,
            "duration_ns": 1,
            "reported_responses": 1,
            "overflowed": false
        }
    }))
    .expect("legacy totals without request output remain readable");
    assert_eq!(old_shape.request_output, None);
    let encoded_old_shape =
        serde_json::to_value(old_shape).expect("serialize totals without a request pair");
    assert!(encoded_old_shape.get("request_output").is_none());
    assert_eq!(
        encoded_old_shape["stream_output"],
        json!({
            "output_tokens": 1_000_000,
            "duration_ns": 1,
            "reported_responses": 1,
            "overflowed": false
        })
    );

    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider_with_request_output(
        TokenMeasurements {
            output_tokens: Some(120),
            ..TokenMeasurements::default()
        },
        Some(NonZeroU64::new(2_500_000_000).expect("positive request duration")),
    );
    let record = turn_metrics_record(totals);
    assert_eq!(
        serde_json::to_value(&record).expect("serialize measured record")["totals"]
            ["request_output"],
        json!({
            "output_tokens": 120,
            "duration_ns": 2_500_000_000u64,
            "reported_responses": 1,
            "overflowed": false
        })
    );
    assert_roundtrip(record);
}

#[test]
fn turn_metrics_track_paired_cache_usage_with_mixed_partial_invalid_and_zero_responses() {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(10),
        cache_read_input_tokens: Some(4),
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(0),
        cache_read_input_tokens: Some(0),
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: None,
        cache_read_input_tokens: Some(2),
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(5),
        cache_read_input_tokens: None,
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(3),
        cache_read_input_tokens: Some(7),
        ..TokenMeasurements::default()
    });
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(20),
        cache_read_input_tokens: Some(20),
        ..TokenMeasurements::default()
    });

    assert_eq!(totals.completed_responses, 6);
    assert_eq!(totals.input_tokens, metric_count(38, 5, false));
    assert_eq!(totals.cache_read_input_tokens, metric_count(33, 5, false));
    assert_eq!(totals.uncached_input_tokens, metric_count(6, 3, false));
    assert_eq!(
        totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 30,
            cache_read_input_tokens: 24,
            reported_responses: 3,
            overflowed: false,
        })
    );

    let mut unpaired = TurnMetricsTotals::default();
    unpaired.observe_provider(TokenMeasurements {
        input_tokens: Some(9),
        ..TokenMeasurements::default()
    });
    unpaired.observe_provider(TokenMeasurements {
        cache_read_input_tokens: Some(2),
        ..TokenMeasurements::default()
    });
    unpaired.observe_provider(TokenMeasurements {
        input_tokens: Some(1),
        cache_read_input_tokens: Some(2),
        ..TokenMeasurements::default()
    });
    assert_eq!(unpaired.cache_usage, None);
}

#[test]
fn turn_cache_usage_serde_is_additive_and_preserves_measured_zero_and_overflow() {
    let legacy: TurnMetricsTotals = serde_json::from_value(json!({
        "completed_responses": 1,
        "tool_successes": 0,
        "tool_failures": 0,
        "input_tokens": metric_count(10, 1, false),
        "output_tokens": metric_count(2, 1, false),
        "cache_read_input_tokens": metric_count(4, 1, false),
        "cache_write_input_tokens": metric_count(0, 1, false),
    }))
    .expect("legacy totals without cache usage remain readable");
    assert_eq!(legacy.cache_usage, None);
    let encoded_legacy = serde_json::to_value(legacy).expect("serialize legacy totals");
    assert!(encoded_legacy.get("cache_usage").is_none());

    let measured_zero = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(0, 1, false),
        cache_read_input_tokens: metric_count(0, 1, false),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 0,
            cache_read_input_tokens: 0,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    let encoded_zero =
        serde_json::to_value(measured_zero).expect("serialize measured-zero cache usage");
    assert_eq!(
        encoded_zero["cache_usage"],
        json!({
            "input_tokens": 0,
            "cache_read_input_tokens": 0,
            "reported_responses": 1,
            "overflowed": false
        })
    );
    assert_eq!(
        serde_json::from_value::<TurnMetricsTotals>(encoded_zero)
            .expect("deserialize measured-zero cache usage"),
        measured_zero
    );

    let overflowed_usage = TurnCacheUsage {
        input_tokens: u64::MAX,
        cache_read_input_tokens: u64::MAX,
        reported_responses: u64::MAX,
        overflowed: true,
    };
    let copied = overflowed_usage;
    assert_eq!(copied, overflowed_usage);
    assert_eq!(
        TurnCacheUsage::default(),
        TurnCacheUsage {
            input_tokens: 0,
            cache_read_input_tokens: 0,
            reported_responses: 0,
            overflowed: false,
        }
    );
    let overflowed_totals = TurnMetricsTotals {
        cache_usage: Some(overflowed_usage),
        ..TurnMetricsTotals::default()
    };
    let mut record = turn_metrics_record(overflowed_totals);
    record.intervals.push(TurnInterval {
        record_id: "record-1".to_string(),
        index: 0,
        tool_execution_id: None,
        duration_ms: 1,
        completed_at_ms: 2,
        totals: measured_zero,
    });
    let view = TurnMetricsView::from(record.clone());
    assert_roundtrip(record);
    assert_roundtrip(view);
    assert_roundtrip(TurnMetricsSummary {
        totals: overflowed_totals,
        subagent_totals: Some(TurnMetricsTotals {
            cache_usage: Some(TurnCacheUsage::default()),
            ..TurnMetricsTotals::default()
        }),
        last_root_turn: Some(turn_metrics_record(measured_zero)),
        ..TurnMetricsSummary::default()
    });
}

#[test]
fn turn_cache_usage_observation_and_merge_saturate_and_propagate_overflow() {
    let mut totals = TurnMetricsTotals {
        cache_usage: Some(TurnCacheUsage {
            input_tokens: u64::MAX,
            cache_read_input_tokens: u64::MAX - 2,
            reported_responses: u64::MAX,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(3),
        cache_read_input_tokens: Some(3),
        ..TokenMeasurements::default()
    });
    assert_eq!(
        totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: u64::MAX,
            cache_read_input_tokens: u64::MAX,
            reported_responses: u64::MAX,
            overflowed: true,
        })
    );

    let saturated_root = TurnMetricsRecord {
        totals: TurnMetricsTotals {
            cache_usage: Some(TurnCacheUsage {
                input_tokens: u64::MAX,
                cache_read_input_tokens: u64::MAX - 4,
                reported_responses: u64::MAX,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let overflowing_child = TurnMetricsRecord {
        record_id: "child".to_string(),
        parent_record_id: Some("record-1".to_string()),
        totals: TurnMetricsTotals {
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 1,
                cache_read_input_tokens: 10,
                reported_responses: 1,
                overflowed: true,
            }),
            ..TurnMetricsTotals::default()
        },
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    summary.push(&saturated_root);
    summary.push(&overflowing_child);
    assert_eq!(
        summary.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: u64::MAX,
            cache_read_input_tokens: u64::MAX,
            reported_responses: u64::MAX,
            overflowed: true,
        })
    );
    assert_eq!(
        summary
            .subagent_totals
            .expect("subagent totals")
            .cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 1,
            cache_read_input_tokens: 10,
            reported_responses: 1,
            overflowed: true,
        })
    );

    let flagged = TurnMetricsRecord {
        record_id: "flagged".to_string(),
        totals: TurnMetricsTotals {
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 2,
                cache_read_input_tokens: 1,
                reported_responses: 1,
                overflowed: true,
            }),
            ..TurnMetricsTotals::default()
        },
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let mut propagated = TurnMetricsSummary::default();
    propagated.push(&flagged);
    assert_eq!(
        propagated.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 2,
            cache_read_input_tokens: 1,
            reported_responses: 1,
            overflowed: true,
        })
    );
}

#[test]
fn turn_metrics_summary_uses_legacy_cache_usage_fallback_only_per_record() {
    let totals = |completed_responses: u64,
                  input_tokens: TurnMetricCount,
                  cache_read_input_tokens: TurnMetricCount,
                  uncached_input_tokens: TurnMetricCount,
                  cache_usage: Option<TurnCacheUsage>| TurnMetricsTotals {
        completed_responses,
        tool_successes: 1,
        input_tokens,
        cache_read_input_tokens,
        uncached_input_tokens,
        cache_usage,
        ..TurnMetricsTotals::default()
    };
    let record = |id: &str, totals| TurnMetricsRecord {
        record_id: id.to_string(),
        agent_id: AgentId::new("agent-legacy"),
        turn_id: TurnId::new(id),
        totals,
        ..turn_metrics_record(TurnMetricsTotals::default())
    };

    let valid_single = record(
        "single",
        totals(
            1,
            metric_count(10, 1, false),
            metric_count(4, 1, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let valid_zero_reads = record(
        "zero-reads",
        totals(
            2,
            metric_count(11, 2, false),
            metric_count(0, 2, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let valid_uncached = record(
        "uncached",
        totals(
            2,
            metric_count(14, 2, false),
            metric_count(4, 2, false),
            metric_count(10, 2, false),
            None,
        ),
    );
    let unproven = record(
        "unproven",
        totals(
            2,
            metric_count(14, 2, false),
            metric_count(4, 2, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let inconsistent_uncached = record(
        "inconsistent",
        totals(
            2,
            metric_count(14, 2, false),
            metric_count(4, 2, false),
            metric_count(9, 2, false),
            None,
        ),
    );
    let partial_input = record(
        "partial-input",
        totals(
            2,
            metric_count(10, 1, false),
            metric_count(4, 2, false),
            metric_count(6, 2, false),
            None,
        ),
    );
    let partial_cache = record(
        "partial-cache",
        totals(
            2,
            metric_count(10, 2, false),
            metric_count(4, 1, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let overflowed_input = record(
        "overflowed-input",
        totals(
            2,
            metric_count(10, 2, true),
            metric_count(4, 2, false),
            metric_count(6, 2, false),
            None,
        ),
    );
    let reads_exceed_input = record(
        "reads-exceed-input",
        totals(
            2,
            metric_count(4, 2, false),
            metric_count(6, 2, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let saturated_count = record(
        "saturated",
        totals(
            u64::MAX,
            metric_count(0, u64::MAX, false),
            metric_count(0, u64::MAX, false),
            TurnMetricCount::default(),
            None,
        ),
    );
    let empty = record(
        "empty",
        totals(
            0,
            TurnMetricCount::default(),
            TurnMetricCount::default(),
            TurnMetricCount::default(),
            None,
        ),
    );
    let explicit = record(
        "explicit",
        totals(
            1,
            metric_count(10, 1, false),
            metric_count(4, 1, false),
            TurnMetricCount::default(),
            Some(TurnCacheUsage {
                input_tokens: 100,
                cache_read_input_tokens: 50,
                reported_responses: 2,
                overflowed: false,
            }),
        ),
    );

    let mut summary = TurnMetricsSummary::default();
    for record in [
        &valid_single,
        &valid_zero_reads,
        &valid_uncached,
        &unproven,
        &inconsistent_uncached,
        &partial_input,
        &partial_cache,
        &overflowed_input,
        &reads_exceed_input,
        &saturated_count,
        &empty,
        &explicit,
    ] {
        summary.push(record);
    }
    assert_eq!(summary.totals.tool_successes, 12);
    assert_eq!(
        summary.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 135,
            cache_read_input_tokens: 58,
            reported_responses: 7,
            overflowed: false,
        })
    );
    assert_eq!(valid_single.totals.cache_usage, None);
    assert_eq!(valid_uncached.totals.cache_usage, None);
}

#[test]
fn turn_metrics_summary_merges_cache_usage_across_nested_children_without_rewriting_records() {
    let record = |id: &str, parent: Option<&str>, totals| TurnMetricsRecord {
        record_id: id.to_string(),
        parent_record_id: parent.map(str::to_string),
        agent_id: AgentId::new("agent-tree"),
        turn_id: TurnId::new(id),
        totals,
        ..turn_metrics_record(TurnMetricsTotals::default())
    };
    let legacy_root = record(
        "root-1",
        None,
        TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: metric_count(20, 2, false),
            cache_read_input_tokens: metric_count(0, 2, false),
            ..TurnMetricsTotals::default()
        },
    );
    let explicit_child = record(
        "child",
        Some("root-1"),
        TurnMetricsTotals {
            completed_responses: 2,
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 30,
                cache_read_input_tokens: 10,
                reported_responses: 2,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
    );
    let legacy_nested = record(
        "nested",
        Some("child"),
        TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: metric_count(12, 2, false),
            cache_read_input_tokens: metric_count(3, 2, false),
            uncached_input_tokens: metric_count(9, 2, false),
            ..TurnMetricsTotals::default()
        },
    );
    let invalid_child = record(
        "invalid-child",
        Some("root-1"),
        TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: metric_count(8, 2, false),
            cache_read_input_tokens: metric_count(2, 2, false),
            ..TurnMetricsTotals::default()
        },
    );
    let later_root = record(
        "root-2",
        None,
        TurnMetricsTotals {
            completed_responses: 1,
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 5,
                cache_read_input_tokens: 5,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
    );

    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    for record in [
        &legacy_root,
        &explicit_child,
        &legacy_nested,
        &invalid_child,
        &later_root,
    ] {
        summary.push(record);
    }

    assert_eq!(summary.root_turns, 2);
    assert_eq!(summary.subagent_turns, 3);
    assert_eq!(summary.totals.completed_responses, 9);
    assert_eq!(
        summary.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 67,
            cache_read_input_tokens: 18,
            reported_responses: 7,
            overflowed: false,
        })
    );
    let subagent_totals = summary.subagent_totals.expect("subagent totals");
    assert_eq!(subagent_totals.completed_responses, 6);
    assert_eq!(
        subagent_totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 42,
            cache_read_input_tokens: 13,
            reported_responses: 4,
            overflowed: false,
        })
    );
    assert_eq!(legacy_root.totals.cache_usage, None);
    assert_eq!(
        summary
            .last_root_turn
            .as_ref()
            .expect("last root turn")
            .totals
            .cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 5,
            cache_read_input_tokens: 5,
            reported_responses: 1,
            overflowed: false,
        })
    );
    assert_roundtrip(summary);
}

#[test]
fn turn_interval_cache_usage_is_exclusive_and_does_not_aggregate_into_execution() {
    let whole_totals = TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: metric_count(100, 2, false),
        cache_read_input_tokens: metric_count(50, 2, false),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 100,
            cache_read_input_tokens: 50,
            reported_responses: 2,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    let first_totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(10, 1, false),
        cache_read_input_tokens: metric_count(4, 1, false),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 10,
            cache_read_input_tokens: 4,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    let legacy_interval_totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(6, 1, false),
        cache_read_input_tokens: metric_count(2, 1, false),
        ..TurnMetricsTotals::default()
    };
    let mut record = turn_metrics_record(whole_totals);
    record.parent_record_id = Some("parent".to_string());
    record.intervals = vec![
        TurnInterval {
            record_id: "record-1".to_string(),
            index: 0,
            tool_execution_id: Some("exec-1".to_string()),
            duration_ms: 10,
            completed_at_ms: 30,
            totals: first_totals,
        },
        TurnInterval {
            record_id: "record-1".to_string(),
            index: 1,
            tool_execution_id: None,
            duration_ms: 20,
            completed_at_ms: 50,
            totals: legacy_interval_totals,
        },
    ];
    let mut summary = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    summary.push(&record);
    assert_eq!(
        summary.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 100,
            cache_read_input_tokens: 50,
            reported_responses: 2,
            overflowed: false,
        }),
        "summary folds execution totals without adding interval totals"
    );
    assert_eq!(summary.subagent_totals.expect("subagent totals"), whole_totals);

    let view = TurnMetricsView::from(record);
    let latest = view.select_interval(None).expect("latest interval");
    assert_eq!(latest.record.totals, legacy_interval_totals);
    assert_eq!(latest.record.totals.cache_usage, None);
    let first = view.select_interval(Some(0)).expect("first interval");
    assert_eq!(first.record.totals, first_totals);
    assert_eq!(
        first.record.totals.cache_usage,
        Some(TurnCacheUsage {
            input_tokens: 10,
            cache_read_input_tokens: 4,
            reported_responses: 1,
            overflowed: false,
        })
    );
}

#[test]
fn child_display_dtos_are_safe_and_roundtrip() {
    let thinking = ThinkingDisplay {
        turn_id: TurnId::new("turn-child"),
        text: "private reasoning shown only in display".to_string(),
    };
    let mut source = DialogMessage::assistant(
        "answer",
        vec![ToolCallRequest {
            id: "private-call-id".to_string(),
            name: "read_file".to_string(),
            arguments: args(&[("path", json!("/private/credential"))]),
        }],
        42,
    );
    source.extra.insert(
        THINKING_DISPLAY_KEY.to_string(),
        serde_json::to_value(&thinking).expect("serialize thinking display"),
    );
    source.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        json!({"private": "continuation"}),
    );
    source
        .extra
        .insert("private_extension_data".to_string(), json!("hidden"));

    let display = SubagentMessage::from_dialog(&source);
    assert_eq!(display.role, Role::Assistant);
    assert_eq!(display.content, "answer");
    assert_eq!(display.tool_call_names, vec!["read_file"]);
    assert_eq!(display.thinking, Some(thinking.clone()));
    assert_eq!(display.anchor, None);
    assert_eq!(display.presentation, None);
    assert!(serde_json::to_value(&display)
        .expect("serialize display")
        .get("presentation")
        .is_none());
    assert_roundtrip(display.clone());

    let rendered = display.to_dialog();
    assert_eq!(rendered.role, Role::Assistant);
    assert_eq!(rendered.content, "answer");
    assert_eq!(rendered.timestamp_ms, 0);
    assert_eq!(rendered.tool_calls.len(), 1);
    assert_eq!(rendered.tool_calls[0].id, "");
    assert_eq!(rendered.tool_calls[0].name, "read_file");
    assert!(rendered.tool_calls[0].arguments.is_empty());
    assert_eq!(
        serde_json::from_value::<ThinkingDisplay>(
            rendered.extra[THINKING_DISPLAY_KEY].clone()
        )
        .expect("display thinking survives projection"),
        thinking
    );
    assert_eq!(rendered.extra.len(), 1);
    assert!(!rendered.extra.contains_key(PROVIDER_CONTINUATION_KEY));
    assert!(!rendered.extra.contains_key("private_extension_data"));

    let anchor = root_turn_display_anchor(TurnDisplayAnchorKind::ExecutionInput);
    let mut task = DialogMessage::user("child task", 7);
    task.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(&anchor).expect("serialize display anchor"),
    );
    let task_display = SubagentMessage::from_dialog(&task);
    assert_eq!(task_display.anchor, Some(anchor.clone()));
    assert_eq!(
        task_display.to_dialog().turn_display_anchor(),
        Some(anchor)
    );

    let mut invalid_anchor = DialogMessage::user("child task", 7);
    invalid_anchor.extra.insert(
        TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(root_turn_display_anchor(
            TurnDisplayAnchorKind::FinalReply,
        ))
        .expect("serialize invalid display anchor"),
    );
    assert_eq!(
        SubagentMessage::from_dialog(&invalid_anchor).anchor,
        None,
        "invalid message anchors are not projected"
    );

    let summary = SubagentSummary {
        child_agent_id: AgentId::new("agent-child"),
        parent_agent_id: AgentId::new("agent-parent"),
        role: Some("writer".to_string()),
        title: Some("Writer".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        running: true,
        task_summary: Some("Draft a concise report".to_string()),
        created_at: None,
        resumed_at: None,
        failed: Some(false),
        retryable: Some(true),
    };
    let view = SubagentView {
        summary: summary.clone(),
        messages: vec![display.clone()],
        live: vec![
            SubagentActivity::Message(display),
            SubagentActivity::Thinking("thinking fragment".to_string()),
            SubagentActivity::Answer("answer fragment".to_string()),
            SubagentActivity::Error("visible error".to_string()),
            SubagentActivity::ToolStarted {
                call_id: "call-1".to_string(),
                name: "read_file".to_string(),
                presentation: None,
            },
            SubagentActivity::ToolChunk {
                call_id: "call-1".to_string(),
                stream: "stdout".to_string(),
                text: "chunk".to_string(),
                presentation: None,
            },
            SubagentActivity::ToolCompleted {
                call_id: "call-1".to_string(),
                name: "read_file".to_string(),
                is_error: false,
                content: "result".to_string(),
                truncated: true,
                duration_ms: 10,
                delegated: true,
                presentation: None,
            },
        ],
        metrics: vec![sample_turn_metrics_view()],
        truncated: false,
    };
    assert_roundtrip(summary);
    assert_roundtrip(view.clone());

    let encoded_completion = serde_json::to_value(SubagentActivity::ToolCompleted {
        call_id: "call-1".to_string(),
        name: "read_file".to_string(),
        is_error: false,
        content: "result".to_string(),
        truncated: true,
        duration_ms: 10,
        delegated: true,
        presentation: None,
    })
    .expect("serialize tool completion activity");
    assert_eq!(encoded_completion["kind"], json!("tool_completed"));
    assert_eq!(
        encoded_completion["data"],
        json!({
            "call_id": "call-1",
            "name": "read_file",
            "is_error": false,
            "content": "result",
            "truncated": true,
            "duration_ms": 10,
            "delegated": true
        })
    );
    let encoded_activity = serde_json::to_value(SubagentActivity::ToolStarted {
        call_id: "call-1".to_string(),
        name: "read_file".to_string(),
        presentation: None,
    })
    .expect("serialize tagged child activity");
    assert_eq!(encoded_activity["kind"], json!("tool_started"));
    assert_eq!(
        encoded_activity["data"],
        json!({"call_id": "call-1", "name": "read_file"})
    );
    assert!(encoded_activity["data"].get("presentation").is_none());
}

fn child_tool_message(
    session_id: &SessionId,
    agent_id: &str,
    call_id: &str,
    name: &str,
    output: &str,
    mode: ToolPresentationMode,
    child_agent_id: Option<&str>,
) -> DialogMessage {
    let call = ToolCallRequest {
        id: call_id.to_string(),
        name: name.to_string(),
        arguments: Map::new(),
    };
    let result = ToolCallResult {
        call_id: call_id.to_string(),
        name: name.to_string(),
        output: output.to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        session_id.clone(),
        AgentId::new(agent_id),
        TurnId::new("turn-child"),
        format!("exec-{call_id}"),
        Some("exec-parent".to_string()),
        false,
        &call,
    ));
    let handle = owner.handle();
    handle.configure(ToolPresentationHints {
        mode,
        title: Some(name.to_string()),
        target: None,
        summary: Some("display summary".to_string()),
    });
    if let Some(child_agent_id) = child_agent_id {
        handle.add_child(AgentId::new(child_agent_id));
    }
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("finish child tool presentation");
    let mut message = DialogMessage::tool_result(&result, 42);
    finished.write_metadata(&mut message);
    message
}

#[test]
fn child_tool_projection_sanitizes_reference_body_and_retains_typed_links() {
    let session = SessionId::new("session-nested-child");
    let reference = child_tool_message(
        &session,
        "agent-child-parent",
        "call-nested",
        "spawn_subagent",
        "NESTED-BRIDGE-BODY-SENTINEL",
        ToolPresentationMode::Reference,
        Some("agent-child-nested"),
    );
    assert!(reference.content.contains("NESTED-BRIDGE-BODY-SENTINEL"));

    let projected = SubagentMessage::from_dialog(&reference);
    assert_eq!(projected.role, Role::Tool);
    assert!(
        projected.content.is_empty(),
        "reference bridge body is removed from the projected message body"
    );
    let presentation = projected
        .presentation
        .as_ref()
        .expect("tool message retains its typed presentation");
    assert_eq!(presentation.mode, ToolPresentationMode::Reference);
    assert_eq!(presentation.session_id, session);
    assert_eq!(presentation.content, None);
    assert_eq!(
        presentation.references,
        vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("agent-child-nested"),
        }]
    );
    assert!(!presentation.summary.contains("NESTED-BRIDGE-BODY-SENTINEL"));
    let encoded = serde_json::to_string(&projected).expect("serialize projected reference message");
    assert!(!encoded.contains("NESTED-BRIDGE-BODY-SENTINEL"));
    assert_roundtrip(projected);

    let inline = child_tool_message(
        &session,
        "agent-child-parent",
        "call-inline",
        "read_file",
        "VISIBLE-RESULT",
        ToolPresentationMode::Inline,
        Some("agent-child-nested"),
    );
    let projected_inline = SubagentMessage::from_dialog(&inline);
    assert_eq!(projected_inline.content, "VISIBLE-RESULT");
    let inline_presentation = projected_inline
        .presentation
        .as_ref()
        .expect("non-reference tool keeps presentation");
    assert_eq!(inline_presentation.mode, ToolPresentationMode::Inline);
    assert_eq!(inline_presentation.session_id, session);
    assert_eq!(inline_presentation.content.as_deref(), Some("VISIBLE-RESULT"));
    assert_eq!(
        inline_presentation.references,
        vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("agent-child-nested"),
        }]
    );
    assert_roundtrip(projected_inline);

    let legacy = DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call-legacy".to_string(),
            name: "read_file".to_string(),
            output: "LEGACY-BODY".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        },
        43,
    );
    let projected_legacy = SubagentMessage::from_dialog(&legacy);
    let fallback = projected_legacy
        .presentation
        .expect("legacy tool messages use the generic fallback");
    assert_eq!(fallback.mode, ToolPresentationMode::Collapsible);
    assert_eq!(fallback.name, "tool");
    assert_eq!(fallback.title, "tool");
    assert_eq!(fallback.status, ToolPresentationStatus::Failed);
    assert!(fallback.execution_id.starts_with("legacy-"));
    assert_eq!(fallback.content.as_deref(), Some("LEGACY-BODY"));
    assert!(fallback.references.is_empty());
    assert_eq!(projected_legacy.content, "LEGACY-BODY");
}

#[test]
fn child_tool_activity_presentation_roundtrips_and_borrowed_events_expose_snapshot() {
    let call = ToolCallRequest {
        id: "call-presented".to_string(),
        name: "read_file".to_string(),
        arguments: Map::new(),
    };
    let result = ToolCallResult {
        call_id: "call-presented".to_string(),
        name: "read_file".to_string(),
        output: "activity-body".to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let mut presentation = ToolPresentation::running(
        SessionId::new("session-presentation"),
        AgentId::new("agent-root"),
        TurnId::new("turn-1"),
        "exec-presented".to_string(),
        None,
        true,
        &call,
    );
    presentation.status = ToolPresentationStatus::Succeeded;
    presentation.revision = 1;
    presentation.content = Some("activity-body".to_string());
    presentation.preview = Some(ToolPreview {
        title: "Read file".to_string(),
        message: "following the latest output".to_string(),
        max_lines: 4,
        kind: ToolPreviewKind::Tool,
    });
    presentation.result_segments = vec![ToolResultSegment {
        format: TextFormat::Markdown,
        text: "**rendered result**".to_string(),
        max_lines: None,
    }];
    let started = ToolCallStartedEvent {
        session_id: SessionId::new("session-presentation"),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        call: call.clone(),
    };
    let chunk = ToolOutputChunkEvent {
        session_id: SessionId::new("session-presentation"),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        call_id: "call-presented".to_string(),
        stream: "stdout".to_string(),
        chunk: "chunk".to_string(),
    };
    let completed = ToolCallCompletedEvent {
        session_id: SessionId::new("session-presentation"),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        result,
        duration_ms: 5,
        feedback: ToolFeedback::Standard,
    };

    for (event, expected) in [
        (
            ChildDisplayEvent::ToolStarted {
                event: &started,
                presentation: Some(&presentation),
            },
            "started",
        ),
        (
            ChildDisplayEvent::ToolChunk {
                event: &chunk,
                presentation: Some(&presentation),
            },
            "chunk",
        ),
        (
            ChildDisplayEvent::ToolCompleted {
                event: &completed,
                presentation: Some(&presentation),
            },
            "completed",
        ),
    ] {
        match event {
            ChildDisplayEvent::ToolStarted {
                event: started_event,
                presentation: snapshot,
            } => {
                assert_eq!(expected, "started");
                assert_eq!(started_event.call.id, "call-presented");
                assert_eq!(snapshot, Some(&presentation));
            }
            ChildDisplayEvent::ToolChunk {
                event: chunk_event,
                presentation: snapshot,
            } => {
                assert_eq!(expected, "chunk");
                assert_eq!(chunk_event.chunk, "chunk");
                assert_eq!(snapshot, Some(&presentation));
            }
            ChildDisplayEvent::ToolCompleted {
                event: completed_event,
                presentation: snapshot,
            } => {
                assert_eq!(expected, "completed");
                assert_eq!(completed_event.result.call_id, "call-presented");
                assert_eq!(snapshot, Some(&presentation));
            }
            _ => panic!("unexpected borrowed child event"),
        }
    }

    let activities = [
        SubagentActivity::ToolStarted {
            call_id: "call-presented".to_string(),
            name: "read_file".to_string(),
            presentation: Some(presentation.clone()),
        },
        SubagentActivity::ToolChunk {
            call_id: "call-presented".to_string(),
            stream: "stdout".to_string(),
            text: "chunk".to_string(),
            presentation: Some(presentation.clone()),
        },
        SubagentActivity::ToolCompleted {
            call_id: "call-presented".to_string(),
            name: "read_file".to_string(),
            is_error: false,
            content: "activity-body".to_string(),
            truncated: false,
            duration_ms: 5,
            delegated: false,
            presentation: Some(presentation),
        },
    ];
    for activity in activities {
        let encoded = serde_json::to_value(&activity).expect("serialize presented activity");
        assert!(encoded["data"].get("presentation").is_some());
        assert_eq!(
            encoded["data"]["presentation"]["preview"],
            json!({
                "title": "Read file",
                "message": "following the latest output",
                "max_lines": 4,
                "kind": "tool"
            })
        );
        assert_eq!(
            encoded["data"]["presentation"]["result_segments"],
            json!([{"format": "markdown", "text": "**rendered result**"}])
        );
        assert!(encoded["data"]["presentation"]
            .get("result_markdown")
            .is_none());
        assert_roundtrip(activity);
    }
}

#[test]
fn turn_interval_serde_is_additive_and_omits_empty_or_absent_fields() {
    let totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(10, 1, false),
        output_tokens: metric_count(4, 1, false),
        ..TurnMetricsTotals::default()
    };
    let with_execution = TurnInterval {
        record_id: "record-1".to_string(),
        index: 0,
        tool_execution_id: Some("exec-1".to_string()),
        duration_ms: 25,
        completed_at_ms: 100,
        totals,
    };
    assert_roundtrip(with_execution.clone());
    let without_execution = TurnInterval {
        record_id: "record-1".to_string(),
        index: 1,
        tool_execution_id: None,
        duration_ms: 50,
        completed_at_ms: 200,
        totals,
    };
    let encoded_interval =
        serde_json::to_value(&without_execution).expect("serialize interval");
    assert!(encoded_interval.get("tool_execution_id").is_none());
    assert_roundtrip(without_execution.clone());
    let decoded_missing_execution: TurnInterval = serde_json::from_value(json!({
        "record_id": "record-1",
        "index": 1,
        "duration_ms": 50,
        "completed_at_ms": 200,
        "totals": totals,
    }))
    .expect("missing optional execution id defaults");
    assert_eq!(decoded_missing_execution, without_execution);

    let mut record = turn_metrics_record(totals);
    assert!(record.intervals.is_empty());
    let encoded_legacy_record =
        serde_json::to_value(&record).expect("serialize legacy record");
    assert!(encoded_legacy_record.get("intervals").is_none());
    assert!(encoded_legacy_record.get("response_ledger").is_none());
    let decoded_legacy_record: TurnMetricsRecord =
        serde_json::from_value(encoded_legacy_record).expect("legacy record deserializes");
    assert!(decoded_legacy_record.intervals.is_empty());
    assert!(!decoded_legacy_record.response_ledger);

    let mut ledger_record = turn_metrics_record(totals);
    ledger_record.response_ledger = true;
    let encoded_ledger_record =
        serde_json::to_value(&ledger_record).expect("serialize response-ledger record");
    assert_eq!(encoded_ledger_record["response_ledger"], json!(true));
    assert!(encoded_ledger_record.get("intervals").is_none());
    let decoded_ledger_record: TurnMetricsRecord =
        serde_json::from_value(encoded_ledger_record).expect("response-ledger record deserializes");
    assert!(decoded_ledger_record.response_ledger);
    assert_roundtrip(ledger_record.clone());
    let ledger_view = TurnMetricsView::from(ledger_record);
    let encoded_ledger_view =
        serde_json::to_value(&ledger_view).expect("serialize response-ledger view");
    assert_eq!(encoded_ledger_view["response_ledger"], json!(true));
    assert!(encoded_ledger_view.get("record").is_none());
    let decoded_ledger_view: TurnMetricsView = serde_json::from_value(encoded_ledger_view)
        .expect("response-ledger view deserializes");
    assert!(decoded_ledger_view.record.response_ledger);

    record.intervals = vec![with_execution.clone(), without_execution.clone()];
    let encoded_record =
        serde_json::to_value(&record).expect("serialize record with intervals");
    assert_eq!(encoded_record["intervals"][0]["index"], json!(0));
    assert_eq!(
        encoded_record["intervals"][1]["record_id"],
        json!("record-1")
    );
    assert!(encoded_record.get("response_ledger").is_none());
    assert_roundtrip(record.clone());

    let view = TurnMetricsView::from(record);
    let encoded_view = serde_json::to_value(&view).expect("serialize view with intervals");
    assert!(encoded_view.get("record").is_none());
    assert!(encoded_view.get("response_ledger").is_none());
    assert_eq!(
        encoded_view["intervals"][0]["tool_execution_id"],
        json!("exec-1")
    );
    assert!(encoded_view["intervals"][1]
        .get("tool_execution_id")
        .is_none());
    assert_roundtrip(view);

    let legacy_view_json =
        serde_json::to_value(sample_turn_metrics_view()).expect("serialize legacy view");
    assert!(legacy_view_json.get("intervals").is_none());
    assert!(legacy_view_json.get("response_ledger").is_none());
    let decoded_view: TurnMetricsView =
        serde_json::from_value(legacy_view_json).expect("legacy view deserializes");
    assert!(decoded_view.record.intervals.is_empty());
    assert!(!decoded_view.record.response_ledger);
}

#[test]
fn turn_interval_selection_projects_exclusive_totals_without_aggregate_leakage() {
    let first_totals = TurnMetricsTotals {
        completed_responses: 1,
        tool_successes: 1,
        input_tokens: metric_count(10, 1, false),
        output_tokens: metric_count(2, 1, false),
        ..TurnMetricsTotals::default()
    };
    let second_totals = TurnMetricsTotals {
        completed_responses: 2,
        tool_failures: 1,
        input_tokens: metric_count(30, 2, false),
        output_tokens: metric_count(5, 2, false),
        ..TurnMetricsTotals::default()
    };
    let whole_totals = TurnMetricsTotals {
        completed_responses: 3,
        tool_successes: 1,
        tool_failures: 1,
        input_tokens: metric_count(40, 3, false),
        output_tokens: metric_count(7, 3, false),
        ..TurnMetricsTotals::default()
    };
    let first = TurnInterval {
        record_id: "record-1".to_string(),
        index: 0,
        tool_execution_id: Some("exec-1".to_string()),
        duration_ms: 100,
        completed_at_ms: 20,
        totals: first_totals,
    };
    let second = TurnInterval {
        record_id: "record-1".to_string(),
        index: 1,
        tool_execution_id: None,
        duration_ms: 200,
        completed_at_ms: 50,
        totals: second_totals,
    };
    let mut record = turn_metrics_record(whole_totals);
    record.status = TurnCompletionStatus::Failed;
    record.completed_at_ms = 50;
    record.duration_ms = 900;
    record.intervals = vec![first.clone(), second.clone()];
    assert!(record.validate_intervals().is_ok());

    let mut summary = TurnMetricsSummary::default();
    summary.push(&record);
    assert_eq!(summary.root_turns, 1);
    assert_eq!(summary.totals.completed_responses, 3);
    assert_eq!(summary.totals.input_tokens, metric_count(40, 3, false));
    assert_eq!(summary.totals.tool_successes, 1);
    assert_eq!(summary.totals.tool_failures, 1);
    assert_eq!(
        summary
            .last_root_turn
            .as_ref()
            .expect("last root turn")
            .totals,
        whole_totals,
        "summary aggregation uses only whole-execution totals, not interval totals"
    );

    record.parent_record_id = Some("parent-1".to_string());
    let view = TurnMetricsView::from(record.clone());
    assert_eq!(view.total_tokens, Some(47));

    let latest = view.select_interval(None).expect("latest interval");
    assert_eq!(latest.record.record_id, "record-1");
    assert_eq!(latest.record.parent_record_id.as_deref(), Some("parent-1"));
    assert_eq!(latest.record.agent_id, AgentId::new("agent-root"));
    assert_eq!(latest.record.turn_id, TurnId::new("turn-1"));
    assert!(!latest.record.response_ledger);
    assert_eq!(latest.record.status, TurnCompletionStatus::Failed);
    assert_eq!(latest.record.completed_at_ms, 50);
    assert_eq!(latest.record.duration_ms, 200);
    assert_eq!(latest.record.totals, second_totals);
    assert!(latest.record.intervals.is_empty());
    assert_eq!(latest.total_tokens, Some(35));
    assert!(serde_json::to_value(&latest)
        .expect("serialize selected view")
        .get("intervals")
        .is_none());

    let selected_first = view.select_interval(Some(0)).expect("first interval");
    assert_eq!(selected_first.record.duration_ms, 100);
    assert_eq!(selected_first.record.completed_at_ms, 20);
    assert_eq!(selected_first.record.totals, first_totals);
    assert!(selected_first.record.intervals.is_empty());
    assert_eq!(selected_first.total_tokens, Some(12));
    assert!(!selected_first.record.response_ledger);
    assert_eq!(selected_first.record.status, TurnCompletionStatus::Failed);
    assert_eq!(view.select_interval(Some(2)), None);
    assert_eq!(view.select_interval(Some(u32::MAX)), None);

    let live_view = first.to_view(
        &AgentId::new("agent-child"),
        &TurnId::new("turn-child"),
        Some("owner-record".to_string()),
    );
    assert_eq!(live_view.record.record_id, "record-1");
    assert_eq!(
        live_view.record.parent_record_id.as_deref(),
        Some("owner-record")
    );
    assert_eq!(live_view.record.agent_id, AgentId::new("agent-child"));
    assert_eq!(live_view.record.turn_id, TurnId::new("turn-child"));
    assert!(live_view.record.response_ledger);
    assert_eq!(live_view.record.status, TurnCompletionStatus::Completed);
    assert_eq!(live_view.record.duration_ms, 100);
    assert_eq!(live_view.record.completed_at_ms, 20);
    assert_eq!(live_view.record.totals, first_totals);
    assert!(live_view.record.intervals.is_empty());
    assert_eq!(live_view.total_tokens, Some(12));
}

#[test]
fn turn_interval_selection_uses_whole_execution_only_for_legacy_default() {
    let totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: metric_count(8, 1, false),
        output_tokens: metric_count(3, 1, false),
        ..TurnMetricsTotals::default()
    };
    let mut legacy_record = turn_metrics_record(totals);
    legacy_record.status = TurnCompletionStatus::ShortCircuited;
    legacy_record.completed_at_ms = 77;
    legacy_record.duration_ms = 33;
    let view = TurnMetricsView::from(legacy_record.clone());
    assert_eq!(view.select_interval(None), Some(view.clone()));
    assert_eq!(view.select_interval(Some(0)), None);
    assert_eq!(view.select_interval(Some(1)), None);

    let legacy_json = serde_json::to_value(&view).expect("serialize legacy view");
    let decoded: TurnMetricsView =
        serde_json::from_value(legacy_json).expect("deserialize legacy view");
    assert_eq!(decoded, view);
    assert_eq!(decoded.select_interval(None), Some(view));

    let stale_derived = TurnMetricsView {
        record: legacy_record,
        total_tokens: Some(999),
    };
    let defaulted = stale_derived
        .select_interval(None)
        .expect("legacy default recomputes derived fields");
    assert_eq!(defaulted.total_tokens, Some(11));
    assert_eq!(defaulted.record.status, TurnCompletionStatus::ShortCircuited);
    assert_eq!(defaulted.record.completed_at_ms, 77);
    assert_eq!(defaulted.record.duration_ms, 33);
    assert!(defaulted.record.intervals.is_empty());
}

#[test]
fn turn_interval_selection_uses_exact_new_response_and_keeps_completed_status() {
    let totals = |completed_responses, input, output| TurnMetricsTotals {
        completed_responses,
        input_tokens: metric_count(input, completed_responses, false),
        output_tokens: metric_count(output, completed_responses, false),
        ..TurnMetricsTotals::default()
    };
    let make_interval =
        |index, tool_execution_id: Option<&str>, completed_at_ms, duration_ms, totals| {
            TurnInterval {
                record_id: "record-1".to_string(),
                index,
                tool_execution_id: tool_execution_id.map(str::to_string),
                duration_ms,
                completed_at_ms,
                totals,
            }
        };
    let mut record = turn_metrics_record(totals(2, 12, 4));
    record.status = TurnCompletionStatus::Failed;
    record.completed_at_ms = 90;
    record.duration_ms = 800;
    record.response_ledger = true;
    record.intervals = vec![
        make_interval(0, Some("exec-1"), 20, 100, totals(1, 4, 1)),
        make_interval(1, None, 50, 300, totals(1, 8, 3)),
    ];
    assert!(record.validate_intervals().is_ok());
    let view = TurnMetricsView::from(record.clone());
    assert_eq!(view.total_tokens, Some(16));

    let latest = view.select_interval(None).expect("latest response");
    assert_eq!(latest.record.status, TurnCompletionStatus::Completed);
    assert!(latest.record.response_ledger);
    assert_eq!(latest.record.completed_at_ms, 50);
    assert_eq!(latest.record.duration_ms, 300);
    assert_eq!(latest.record.totals, totals(1, 8, 3));
    assert!(latest.record.intervals.is_empty());
    assert_eq!(latest.total_tokens, Some(11));

    let first = view.select_interval(Some(0)).expect("first response");
    assert_eq!(first.record.status, TurnCompletionStatus::Completed);
    assert!(first.record.response_ledger);
    assert_eq!(first.record.completed_at_ms, 20);
    assert_eq!(first.record.duration_ms, 100);
    assert_eq!(first.record.totals, totals(1, 4, 1));
    assert_eq!(first.total_tokens, Some(5));
    assert_eq!(view.select_interval(Some(2)), None);
    assert_eq!(view.select_interval(Some(u32::MAX)), None);

    let mut multiple_tool_free = record.clone();
    multiple_tool_free.intervals = vec![
        make_interval(0, None, 10, 5, totals(1, 2, 1)),
        make_interval(1, None, 20, 7, totals(1, 3, 2)),
    ];
    assert!(multiple_tool_free.validate_intervals().is_ok());
    let tool_free_view = TurnMetricsView::from(multiple_tool_free);
    assert_eq!(
        tool_free_view
            .select_interval(Some(0))
            .expect("first tool-free response")
            .record
            .completed_at_ms,
        10
    );
    assert_eq!(
        tool_free_view
            .select_interval(Some(1))
            .expect("second tool-free response")
            .record
            .completed_at_ms,
        20
    );

    let mut empty_new = record.clone();
    empty_new.intervals = Vec::new();
    let empty_new = TurnMetricsView::from(empty_new);
    assert_eq!(empty_new.select_interval(None), None);
    assert_eq!(empty_new.select_interval(Some(0)), None);
}

#[test]
fn turn_interval_validation_rejects_mismatched_identity_order_and_duplicate_indexes() {
    let interval = |record_id: &str, index: u32, tool_execution_id: Option<&str>| TurnInterval {
        record_id: record_id.to_string(),
        index,
        tool_execution_id: tool_execution_id.map(str::to_string),
        duration_ms: 1,
        completed_at_ms: 2,
        totals: TurnMetricsTotals::default(),
    };
    let mut valid = turn_metrics_record(TurnMetricsTotals::default());
    assert!(
        valid.validate_intervals().is_ok(),
        "legacy empty intervals are valid"
    );
    valid.intervals = vec![
        interval("record-1", 0, Some("exec-1")),
        interval("record-1", 1, Some("exec-2")),
    ];
    assert!(valid.validate_intervals().is_ok());
    let mut final_last = valid.clone();
    final_last.intervals[1] = interval("record-1", 1, None);
    assert!(
        final_last.validate_intervals().is_ok(),
        "an interval without a tool execution is valid when last"
    );
    let mut only_final = valid.clone();
    only_final.intervals = vec![interval("record-1", 0, None)];
    assert!(only_final.validate_intervals().is_ok());
    let mut tool_free_before_tool = valid.clone();
    tool_free_before_tool.intervals = vec![
        interval("record-1", 0, None),
        interval("record-1", 1, Some("exec-2")),
    ];
    assert!(
        tool_free_before_tool.validate_intervals().is_ok(),
        "a tool-free response interval need not be last"
    );
    let mut multiple_tool_free = valid.clone();
    multiple_tool_free.intervals = vec![
        interval("record-1", 0, None),
        interval("record-1", 1, None),
    ];
    assert!(
        multiple_tool_free.validate_intervals().is_ok(),
        "multiple tool-free response intervals are valid"
    );

    let mut ledger = turn_metrics_record(TurnMetricsTotals::default());
    ledger.response_ledger = true;
    let mut ledger_interval = interval("record-1", 0, None);
    ledger_interval.totals.completed_responses = 1;
    ledger.intervals = vec![ledger_interval.clone()];
    assert!(
        ledger.validate_intervals().is_ok(),
        "a new interval carries exactly one accepted response"
    );
    let mut ledger_multiple_tool_free = ledger.clone();
    let mut second_ledger_interval = ledger_interval.clone();
    second_ledger_interval.index = 1;
    ledger_multiple_tool_free.intervals = vec![ledger_interval, second_ledger_interval];
    assert!(
        ledger_multiple_tool_free.validate_intervals().is_ok(),
        "new response-ledger records permit multiple tool-free intervals"
    );
    let mut missing_response = ledger.clone();
    missing_response.intervals[0].totals.completed_responses = 0;
    assert!(
        missing_response.validate_intervals().is_err(),
        "a new interval without an accepted response is rejected"
    );
    assert_eq!(
        TurnMetricsView::from(missing_response).select_interval(None),
        None
    );
    let mut double_response = ledger.clone();
    double_response.intervals[0].totals.completed_responses = 2;
    assert!(
        double_response.validate_intervals().is_err(),
        "a new interval with two accepted responses is rejected"
    );

    let mut duplicate_execution = valid.clone();
    duplicate_execution.intervals[1] = interval("record-1", 1, Some("exec-1"));
    assert!(duplicate_execution.validate_intervals().is_err());

    for invalid in [
        vec![interval("record-2", 0, Some("exec-1"))],
        vec![interval("record-1", 1, Some("exec-1"))],
        vec![
            interval("record-1", 0, Some("exec-1")),
            interval("record-1", 0, Some("exec-2")),
        ],
        vec![
            interval("record-1", 0, Some("exec-1")),
            interval("record-1", 2, Some("exec-2")),
        ],
        vec![
            interval("record-1", 1, Some("exec-1")),
            interval("record-1", 0, Some("exec-2")),
        ],
        vec![interval("record-1", 0, Some(""))],
        vec![interval("record-1", 0, Some("   "))],
    ] {
        let mut record = valid.clone();
        record.intervals = invalid;
        let error = record
            .validate_intervals()
            .expect_err("invalid intervals rejected");
        match error {
            rcode_core::CoreError::External { extension, message } => {
                assert_eq!(extension, "rcode-protocol");
                assert!(
                    !message.contains("record-1") && !message.contains("record-2"),
                    "validation errors stay value-free"
                );
            }
            other => panic!("unexpected validation error: {other:?}"),
        }
        let view = TurnMetricsView::from(record);
        assert_eq!(view.select_interval(None), None);
        assert_eq!(view.select_interval(Some(0)), None);
    }
}

#[test]
fn injection_dto_roundtrip_strict_requests_and_event_shape() {
    let target = InjectionTarget {
        session_id: SessionId::new("session/inject"),
        agent_id: AgentId::new("agent/child"),
        execution_id: "execution-1".to_string(),
    };
    assert_roundtrip(target.clone());
    assert_eq!(
        serde_json::to_value(&target).expect("serialize target"),
        json!({
            "session_id": "session/inject",
            "agent_id": "agent/child",
            "execution_id": "execution-1"
        })
    );

    let request = InjectionRequest {
        role: InjectionRole::System,
        content: "notice".to_string(),
        timeout_ms: Some(0),
    };
    assert_roundtrip(request.clone());
    assert_eq!(
        serde_json::to_value(&request).expect("serialize request"),
        json!({
            "role": "system",
            "content": "notice",
            "timeout_ms": 0
        })
    );
    assert_roundtrip(InjectionRequest {
        role: InjectionRole::User,
        content: "next".to_string(),
        timeout_ms: None,
    });
    assert_eq!(
        serde_json::to_value(InjectionRole::User).expect("serialize user role"),
        json!("user")
    );
    assert!(serde_json::from_value::<InjectionRole>(json!("assistant")).is_err());

    let pending = PendingInjection {
        id: "injection-1".to_string(),
        sequence: 2,
        role: InjectionRole::User,
        content: "next".to_string(),
        timeout_ms: None,
        created_at_ms: 1_700_000_000_000,
        source_id: "tui:1".to_string(),
    };
    assert_roundtrip(pending.clone());
    assert_eq!(
        serde_json::to_value(&pending).expect("serialize pending")["timeout_ms"],
        Value::Null
    );

    for (mut value, kind) in [
        (
            serde_json::to_value(&target).expect("serialize target"),
            "target",
        ),
        (
            serde_json::to_value(&request).expect("serialize request"),
            "request",
        ),
        (
            serde_json::to_value(&pending).expect("serialize pending"),
            "pending",
        ),
    ] {
        value
            .as_object_mut()
            .expect("injection DTO serializes as object")
            .insert("unexpected".to_string(), json!(true));
        let accepted = match kind {
            "target" => serde_json::from_value::<InjectionTarget>(value).is_ok(),
            "request" => serde_json::from_value::<InjectionRequest>(value).is_ok(),
            "pending" => serde_json::from_value::<PendingInjection>(value).is_ok(),
            _ => unreachable!(),
        };
        assert!(!accepted, "{kind} must reject unknown fields");
    }

    for (status, expected) in [
        (TurnInjectionStatus::Opened, "opened"),
        (TurnInjectionStatus::Queued, "queued"),
        (TurnInjectionStatus::Interrupting, "interrupting"),
        (TurnInjectionStatus::Inserting, "inserting"),
        (TurnInjectionStatus::Inserted, "inserted"),
        (TurnInjectionStatus::Removed, "removed"),
        (TurnInjectionStatus::Failed, "failed"),
        (TurnInjectionStatus::Closed, "closed"),
    ] {
        assert_eq!(
            serde_json::to_value(status).expect("serialize injection status"),
            json!(expected)
        );
        assert_roundtrip(status);
    }

    let opened = TurnInjectionUpdatedEvent {
        target: target.clone(),
        id: None,
        source_id: None,
        status: TurnInjectionStatus::Opened,
    };
    let wire = serde_json::to_value(&opened).expect("serialize opened event");
    assert!(wire.get("id").is_none());
    assert!(wire.get("source_id").is_none());
    assert_eq!(wire["status"], "opened");
    assert!(wire.get("content").is_none());
    assert_roundtrip(opened);

    let queued = TurnInjectionUpdatedEvent {
        target,
        id: Some("injection-1".to_string()),
        source_id: Some("tui:1".to_string()),
        status: TurnInjectionStatus::Queued,
    };
    let wire = serde_json::to_value(&queued).expect("serialize queued event");
    assert_eq!(wire["id"], "injection-1");
    assert_eq!(wire["source_id"], "tui:1");
    assert_eq!(wire["status"], "queued");
    assert_roundtrip(queued);
}

#[test]
fn user_injection_committed_event_roundtrip_and_wire_shape() {
    let event = UserInjectionCommittedEvent {
        target: InjectionTarget {
            session_id: SessionId::new("session/inject"),
            agent_id: AgentId::new("agent/root"),
            execution_id: "execution-1".to_string(),
        },
        id: "injection-1".to_string(),
        source_id: "tui:1".to_string(),
        content: "continue with the one-line fix".to_string(),
    };
    assert_roundtrip(event.clone());
    assert_eq!(
        serde_json::to_value(&event).expect("serialize committed user injection"),
        json!({
            "target": {
                "session_id": "session/inject",
                "agent_id": "agent/root",
                "execution_id": "execution-1"
            },
            "id": "injection-1",
            "source_id": "tui:1",
            "content": "continue with the one-line fix"
        })
    );
}

#[test]
fn system_injection_committed_event_roundtrip_and_wire_shape() {
    let event = SystemInjectionCommittedEvent {
        target: InjectionTarget {
            session_id: SessionId::new("session/inject"),
            agent_id: AgentId::new("agent/root"),
            execution_id: "execution-1".to_string(),
        },
        id: "injection-2".to_string(),
        source_id: "tui:1".to_string(),
        content: "system notice committed".to_string(),
    };
    assert_roundtrip(event.clone());
    assert_eq!(
        serde_json::to_value(&event).expect("serialize committed system injection"),
        json!({
            "target": {
                "session_id": "session/inject",
                "agent_id": "agent/root",
                "execution_id": "execution-1"
            },
            "id": "injection-2",
            "source_id": "tui:1",
            "content": "system notice committed"
        })
    );
}

#[test]
fn subagent_spec_requires_name_and_hook_request_preserves_legacy_absence() {
    let spec = SubagentSpec {
        name: "writer".to_string(),
        task: "document the protocol crate".to_string(),
        context_mode: ContextMode::Isolated,
        role: None,
        system_prompt_override: None,
        provider_override: None,
        model_override: None,
        thinking_level: None,
        allowed_tools: None,
        max_iterations: None,
        timeout_ms: None,
        extra: Map::new(),
    };
    let encoded = serde_json::to_value(&spec).expect("serialize subagent spec");
    assert_eq!(encoded["name"], json!("writer"));
    assert_eq!(
        serde_json::from_value::<SubagentSpec>(encoded.clone()).expect("deserialize named spec"),
        spec
    );

    let mut spec_without_name = encoded;
    spec_without_name
        .as_object_mut()
        .expect("subagent spec object")
        .remove("name");
    assert!(
        serde_json::from_value::<SubagentSpec>(spec_without_name).is_err(),
        "a create-only spec must require name on the wire"
    );

    let hook_request = SubagentSpawnHookRequest::from(spec.clone());
    assert_eq!(hook_request.name, Some("writer".to_string()));
    assert_eq!(
        SubagentSpec::try_from(hook_request).expect("named hook request converts for fresh launch"),
        spec
    );
    let legacy_hook_request = SubagentSpawnHookRequest {
        name: None,
        ..SubagentSpawnHookRequest::from(spec.clone())
    };
    assert!(
        matches!(
            SubagentSpec::try_from(legacy_hook_request),
            Err(rcode_core::CoreError::Config(_))
        ),
        "a legacy unnamed resume hook request must not become a fresh launch"
    );
    for invalid_name in ["", "   ", "\t\n"] {
        let invalid_hook_request = SubagentSpawnHookRequest {
            name: Some(invalid_name.to_string()),
            ..SubagentSpawnHookRequest::from(spec.clone())
        };
        assert!(
            matches!(
                SubagentSpec::try_from(invalid_hook_request),
                Err(rcode_core::CoreError::Config(_))
            ),
            "blank {invalid_name:?} hook names must not become fresh launches"
        );
    }
    let padded_name_request = SubagentSpawnHookRequest {
        name: Some("  writer  ".to_string()),
        ..SubagentSpawnHookRequest::from(spec.clone())
    };
    assert_eq!(
        SubagentSpec::try_from(padded_name_request)
            .expect("a padded nonblank name is valid")
            .name,
        "  writer  ",
        "conversion preserves the original name verbatim"
    );
}
