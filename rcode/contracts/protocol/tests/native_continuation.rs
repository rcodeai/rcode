use rcode_protocol::*;
use serde_json::{json, Map, Value};

fn object_map(reverse: bool, entries: &[(&str, Value)]) -> Map<String, Value> {
    let mut map = Map::new();
    if reverse {
        for (key, value) in entries.iter().rev() {
            map.insert((*key).to_string(), value.clone());
        }
    } else {
        for (key, value) in entries {
            map.insert((*key).to_string(), value.clone());
        }
    }
    map
}

fn object(reverse: bool, entries: &[(&str, Value)]) -> Value {
    Value::Object(object_map(reverse, entries))
}

#[test]
fn continuation_envelope_has_exact_v1_shape_and_redacted_debug() {
    assert_eq!(PROVIDER_CONTINUATION_KEY, "provider_continuation");
    assert_eq!(TOOL_PRESENTATION_KEY, "tool_presentation");
    for (dialect, wire) in [
        (NativeContinuationDialect::AnthropicMessages, "anthropic_messages"),
        (NativeContinuationDialect::DeepseekChat, "deepseek_chat"),
        (NativeContinuationDialect::KimiChat, "kimi_chat"),
        (NativeContinuationDialect::OpenaiResponses, "openai_responses"),
        (NativeContinuationDialect::DeepseekResponses, "deepseek_responses"),
    ] {
        assert_eq!(serde_json::to_value(dialect).expect("serialize dialect"), json!(wire));
    }

    let capability = NativeContinuationCapability {
        dialect: NativeContinuationDialect::DeepseekResponses,
        scope: "tenant-account-7".to_string(),
    };
    let capability_json = serde_json::to_value(&capability).expect("serialize capability");
    assert_eq!(
        serde_json::from_value::<NativeContinuationCapability>(capability_json)
            .expect("deserialize capability"),
        capability
    );

    let continuation = ProviderContinuation {
        version: 1,
        provider: "openai".to_string(),
        model: "gpt-test".to_string(),
        dialect: NativeContinuationDialect::OpenaiResponses,
        scope: "account-1".to_string(),
        payload: json!({
            "secret_payload": "payload-private",
            "items": [{"type": "message", "id": "item-1"}, {"type": "tool_call", "id": "item-2"}]
        }),
        prefix: "prefix-private-fingerprint".to_string(),
    };
    let encoded = serde_json::to_value(&continuation).expect("serialize continuation");
    assert_eq!(
        encoded,
        json!({
            "version": 1,
            "provider": "openai",
            "model": "gpt-test",
            "dialect": "openai_responses",
            "scope": "account-1",
            "payload": {
                "secret_payload": "payload-private",
                "items": [{"type": "message", "id": "item-1"}, {"type": "tool_call", "id": "item-2"}]
            },
            "prefix": "prefix-private-fingerprint"
        })
    );
    assert_eq!(encoded.as_object().expect("envelope object").len(), 7);
    assert_eq!(
        serde_json::from_value::<ProviderContinuation>(encoded.clone())
            .expect("deserialize continuation"),
        continuation
    );

    let mut unknown_field = encoded;
    unknown_field
        .as_object_mut()
        .expect("envelope object")
        .insert("unexpected".to_string(), json!(true));
    assert!(serde_json::from_value::<ProviderContinuation>(unknown_field).is_err());

    let debug = format!("{continuation:?}");
    assert!(!debug.contains("payload"));
    assert!(!debug.contains("prefix"));
    assert!(!debug.contains("payload-private"));
    assert!(!debug.contains("prefix-private-fingerprint"));
}

#[test]
fn tool_result_error_marker_is_explicit_and_legacy_absence_means_success() {
    assert_eq!(TOOL_RESULT_IS_ERROR_KEY, "tool_result_is_error");

    let failed_result = ToolCallResult {
        call_id: "call-failed".to_string(),
        name: "read_file".to_string(),
        output: "permission denied".to_string(),
        is_error: true,
        truncated: false,
        images: Vec::new(),
    };
    let failed = DialogMessage::tool_result(&failed_result, 10);
    assert_eq!(failed.extra.get(TOOL_RESULT_IS_ERROR_KEY), Some(&Value::Bool(true)));
    let encoded = serde_json::to_value(&failed).expect("serialize failed tool result");
    assert_eq!(encoded["extra"][TOOL_RESULT_IS_ERROR_KEY], json!(true));
    assert_eq!(
        serde_json::from_value::<DialogMessage>(encoded).expect("deserialize failed tool result"),
        failed
    );

    let successful_result = ToolCallResult {
        is_error: false,
        ..failed_result
    };
    let successful = DialogMessage::tool_result(&successful_result, 11);
    assert_eq!(
        successful.extra.get(TOOL_RESULT_IS_ERROR_KEY),
        Some(&Value::Bool(false))
    );

    let legacy: DialogMessage = serde_json::from_value(json!({
        "role": "tool",
        "content": "older result",
        "tool_call_id": "call-old",
        "timestamp_ms": 9
    }))
    .expect("legacy tool message without the error marker remains readable");
    let legacy_is_error = match legacy.extra.get(TOOL_RESULT_IS_ERROR_KEY) {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => panic!("a present non-boolean tool error marker is malformed"),
    };
    assert!(!legacy_is_error);
}

#[test]
fn debug_redacts_continuation_payloads_without_changing_serialization() {
    const SENTINEL: &str = "provider-continuation-debug-sentinel";
    let payload = json!({"token": SENTINEL, "items": ["opaque", "state"]});

    let mut message_extra = Map::new();
    message_extra.insert(PROVIDER_CONTINUATION_KEY.to_string(), payload.clone());
    message_extra.insert("message_wire_extension".to_string(), json!("message-visible"));
    let message = DialogMessage {
        extra: message_extra,
        ..DialogMessage::assistant("answer", Vec::new(), 1)
    };
    let message_debug = format!("{message:?}");
    assert!(!message_debug.contains(SENTINEL));
    assert!(message_debug.contains("message-visible"));
    let message_json = serde_json::to_value(&message).expect("serialize message unchanged");
    assert_eq!(message_json["extra"][PROVIDER_CONTINUATION_KEY], payload);

    let mut request_extra = Map::new();
    request_extra.insert(PROVIDER_CONTINUATION_KEY.to_string(), payload.clone());
    request_extra.insert("request_wire_extension".to_string(), json!("request-visible"));
    let request = LlmRequest {
        provider: "provider-test".to_string(),
        model: "model-test".to_string(),
        system_prompt: None,
        messages: vec![message.clone()],
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms: None,
        streaming_timeout_ms: None,
        max_retries: None,
        thinking_level: None,
        extra: request_extra,
        native_tool_appends: Vec::new(),
    };
    let request_debug = format!("{request:?}");
    assert!(!request_debug.contains(SENTINEL));
    assert!(request_debug.contains("request-visible"));
    let request_json = serde_json::to_value(&request).expect("serialize request unchanged");
    assert_eq!(request_json["extra"][PROVIDER_CONTINUATION_KEY], payload);
    assert_eq!(
        request_json["messages"][0]["extra"][PROVIDER_CONTINUATION_KEY],
        payload
    );

    let mut response_extra = Map::new();
    response_extra.insert(PROVIDER_CONTINUATION_KEY.to_string(), payload.clone());
    response_extra.insert("response_wire_extension".to_string(), json!("response-visible"));
    let response = LlmResponse {
        message,
        finish_reason: FinishReason::Stop,
        usage: TokenUsage::default(),
        request_output_duration_ns: None,
        extra: response_extra,
    };
    let response_debug = format!("{response:?}");
    assert!(!response_debug.contains(SENTINEL));
    assert!(response_debug.contains("response-visible"));
    let response_json = serde_json::to_value(&response).expect("serialize response unchanged");
    assert_eq!(response_json["extra"][PROVIDER_CONTINUATION_KEY], payload);
    assert_eq!(
        response_json["message"]["extra"][PROVIDER_CONTINUATION_KEY],
        payload
    );
}

fn prefix_request(reverse_map_order: bool) -> LlmRequest {
    let arguments = object_map(
        reverse_map_order,
        &[
            ("z", json!([2, 1])),
            (
                "a",
                object(
                    reverse_map_order,
                    &[("y", json!(true)), ("x", json!(false))],
                ),
            ),
        ],
    );
    let assistant = DialogMessage {
        extra: object_map(
            reverse_map_order,
            &[
                (
                    "z",
                    object(
                        reverse_map_order,
                        &[("x", json!(1)), ("a", json!(2))],
                    ),
                ),
                (
                    "a",
                    object(
                        reverse_map_order,
                        &[(
                            "nested",
                            object(
                                reverse_map_order,
                                &[("z", json!([3, 1])), ("a", json!(true))],
                            ),
                        )],
                    ),
                ),
                (THINKING_DISPLAY_KEY, json!({"text": "display-private"})),
                (PROVIDER_CONTINUATION_KEY, json!({"token": "native-private"})),
                (TOOL_PRESENTATION_KEY, json!({"version": 1, "execution_id": "exec-private"})),
            ],
        ),
        ..DialogMessage::assistant(
            "calculating",
            vec![
                ToolCallRequest {
                    id: "call-z".to_string(),
                    name: "zeta".to_string(),
                    arguments,
                },
                ToolCallRequest {
                    id: "call-a".to_string(),
                    name: "alpha".to_string(),
                    arguments: Map::new(),
                },
            ],
            101,
        )
    };
    let tool_message = DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call-z".to_string(),
            name: "zeta".to_string(),
            output: "failed".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        },
        102,
    );
    let tool = ToolDefinition {
        name: "calculate".to_string(),
        description: "two parameters".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "zeta".to_string(),
                description: "first".to_string(),
                param_type: ParamType::String,
                required: true,
                default: Some(object(
                    reverse_map_order,
                    &[("z", json!(1)), ("a", json!([2, 1]))],
                )),
            },
            ParameterSpec {
                name: "alpha".to_string(),
                description: "second".to_string(),
                param_type: ParamType::Integer,
                required: false,
                default: None,
            },
        ],
        raw_json_schema: Some(object(
            reverse_map_order,
            &[
                ("type", json!("object")),
                (
                    "properties",
                    object(
                        reverse_map_order,
                        &[
                            (
                                "zeta",
                                object(reverse_map_order, &[("type", json!("array"))]),
                            ),
                            (
                                "alpha",
                                object(reverse_map_order, &[("type", json!("integer"))]),
                            ),
                        ],
                    ),
                ),
            ],
        )),
    };

    LlmRequest {
        provider: "provider.example".to_string(),
        model: "model-x".to_string(),
        system_prompt: Some("system".to_string()),
        messages: vec![
            assistant,
            tool_message,
            DialogMessage::user("outside-prefix", 103),
        ],
        tools: vec![tool],
        temperature: Some(0.25),
        max_tokens: Some(32),
        timeout_ms: Some(15),
        streaming_timeout_ms: Some(16),
        max_retries: Some(4),
        thinking_level: Some(ThinkingLevel::High),
        extra: object_map(
            reverse_map_order,
            &[
                ("z", json!([4, 2])),
                (
                    "a",
                    object(
                        reverse_map_order,
                        &[
                            ("z", json!(true)),
                            (
                                "nested",
                                object(
                                    reverse_map_order,
                                    &[("b", json!(2)), ("a", json!(1))],
                                ),
                            ),
                        ],
                    ),
                ),
                (THINKING_DISPLAY_KEY, json!({"request_display": "request-display-private"})),
                (PROVIDER_CONTINUATION_KEY, json!({"request_native": "request-native-private"})),
                (TOOL_PRESENTATION_KEY, json!({"version": 1, "execution_id": "request-view"})),
            ],
        ),
        native_tool_appends: Vec::new(),
    }
}

#[test]
fn provider_extra_metadata_is_excluded_from_continuation_prefix() {
    const SENTINEL: &str = "provider-extra-prefix-sentinel";
    let request = prefix_request(false);
    let base = native_continuation_prefix_bytes(&request, 2).expect("base prefix");
    let mut with_extra = request.clone();
    with_extra.messages[1].extra.insert(
        TOOL_PRESENTATION_KEY.to_string(),
        json!({
            "version": 1,
            "execution_id": "exec-extra",
            "provider_extra": {"display": SENTINEL, "nested": [1, {"k": SENTINEL}]}
        }),
    );
    let with_extra_bytes =
        native_continuation_prefix_bytes(&with_extra, 2).expect("prefix with provider extra");
    assert_eq!(
        base, with_extra_bytes,
        "provider_extra storage metadata does not participate in the continuation fingerprint"
    );
    let projection = String::from_utf8_lossy(&with_extra_bytes);
    assert!(!projection.contains("provider_extra"));
    assert!(!projection.contains(SENTINEL));

    let mut changed_extra = with_extra;
    changed_extra.messages[1].extra.insert(
        TOOL_PRESENTATION_KEY.to_string(),
        json!({
            "version": 1,
            "execution_id": "exec-extra",
            "provider_extra": {"display": "other-provider-extra"}
        }),
    );
    assert_eq!(
        with_extra_bytes,
        native_continuation_prefix_bytes(&changed_extra, 2)
            .expect("prefix with changed provider extra"),
        "changing provider_extra never changes the continuation fingerprint"
    );
}

#[test]
fn bgtask_private_extras_are_excluded_from_continuation_prefix() {
    const PRIVATE: &str = "private-extra-value";
    let mut request = prefix_request(false);
    request.messages[2] = DialogMessage::system("report body visible", 104);
    request.messages[2]
        .extra
        .insert("report_sibling".to_string(), json!("kept"));
    request.extra.insert(
        BGTASK_REPORT_KEY.to_string(),
        json!({"description": PRIVATE, "status": "succeeded"}),
    );
    request.messages[1].extra.insert(
        BGTASK_KEY.to_string(),
        json!({"description": PRIVATE, "task_id": "job-1"}),
    );
    request.messages[2].extra.insert(
        BGTASK_REPORT_KEY.to_string(),
        json!({"description": PRIVATE, "result": "private"}),
    );

    let with_private_bytes =
        native_continuation_prefix_bytes(&request, 3).expect("prefix with private extras");
    let mut stripped_request = request.clone();
    assert!(strip_bgtask_extra(&mut stripped_request.extra));
    assert!(strip_bgtask_extra(&mut stripped_request.messages[1].extra));
    assert!(strip_bgtask_extra(&mut stripped_request.messages[2].extra));
    let stripped =
        native_continuation_prefix_bytes(&stripped_request, 3).expect("stripped prefix");
    assert_eq!(
        stripped, with_private_bytes,
        "private background-task extras never change the continuation fingerprint"
    );
    let projection = String::from_utf8_lossy(&with_private_bytes);
    assert!(!projection.contains(&format!("\"{BGTASK_KEY}\"")));
    assert!(!projection.contains(&format!("\"{BGTASK_REPORT_KEY}\"")));
    assert!(!projection.contains(PRIVATE));
    assert!(projection.contains("report_sibling"));
    assert!(projection.contains("report body visible"));

    let mut changed_private = request.clone();
    changed_private.messages[1].extra.insert(
        BGTASK_KEY.to_string(),
        json!({"description": "changed", "task_id": "job-2"}),
    );
    assert_eq!(
        with_private_bytes,
        native_continuation_prefix_bytes(&changed_private, 3)
            .expect("prefix with changed private extras"),
        "changing private background-task extras never changes the continuation fingerprint"
    );
}

#[test]
fn prefix_bytes_are_domain_separated_canonical_and_exclude_unbound_fields() {
    const DOMAIN: &[u8] = b"rcode.provider-continuation.prefix.v2\0";
    let request = prefix_request(false);
    let bytes = native_continuation_prefix_bytes(&request, 2).expect("build prefix preimage");
    assert!(bytes.starts_with(DOMAIN));
    assert_eq!(
        std::str::from_utf8(&bytes[DOMAIN.len()..]).expect("canonical projection is UTF-8"),
        r#"{"extra":{"a":{"nested":{"a":1,"b":2},"z":true},"z":[4,2]},"messages":[{"content":"calculating","extra":{"a":{"nested":{"a":true,"z":[3,1]}},"z":{"a":2,"x":1}},"role":"assistant","tool_call_id":null,"tool_calls":[{"arguments":{"a":{"x":false,"y":true},"z":[2,1]},"id":"call-z","name":"zeta"},{"arguments":{},"id":"call-a","name":"alpha"}]},{"content":"failed","extra":{"tool_result_is_error":true},"role":"tool","tool_call_id":"call-z","tool_calls":[]}],"model":"model-x","provider":"provider.example","system_prompt":"system","tools":[{"description":"two parameters","name":"calculate","parameters":[{"default":{"a":[2,1],"z":1},"description":"first","name":"zeta","param_type":"string","required":true},{"default":null,"description":"second","name":"alpha","param_type":"integer","required":false}],"raw_json_schema":{"properties":{"alpha":{"type":"integer"},"zeta":{"type":"array"}},"type":"object"}}]}"#
    );
    let mut changed_temperature = request.clone();
    changed_temperature.temperature = Some(0.75);
    assert_eq!(
        bytes,
        native_continuation_prefix_bytes(&changed_temperature, 2)
            .expect("temperature does not affect the prefix")
    );

    let mut changed_max_tokens = request.clone();
    changed_max_tokens.max_tokens = Some(64);
    assert_eq!(
        bytes,
        native_continuation_prefix_bytes(&changed_max_tokens, 2)
            .expect("maximum tokens do not affect the prefix")
    );

    let mut changed_thinking_level = request.clone();
    changed_thinking_level.thinking_level =
        Some(ThinkingLevel::Custom("Reasoning-XL_v2".to_string()));
    assert_eq!(
        bytes,
        native_continuation_prefix_bytes(&changed_thinking_level, 2)
            .expect("thinking level does not affect the prefix")
    );

    let mut changed_provider = request.clone();
    changed_provider.provider = "provider.other".to_string();
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_provider, 2)
            .expect("provider participates in the prefix")
    );

    let mut changed_model = request.clone();
    changed_model.model = "model-y".to_string();
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_model, 2)
            .expect("model participates in the prefix")
    );

    let mut changed_system_prompt = request.clone();
    changed_system_prompt.system_prompt = Some("different system".to_string());
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_system_prompt, 2)
            .expect("system prompt participates in the prefix")
    );

    let mut changed_history = request.clone();
    changed_history.messages[0].content = "changed calculating".to_string();
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_history, 2)
            .expect("history participates in the prefix")
    );

    let mut changed_extra = request.clone();
    changed_extra.extra.insert("prefix-bound".to_string(), json!(true));
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_extra, 2)
            .expect("request extras participate in the prefix")
    );

    let different_map_insertion_order = prefix_request(true);
    assert_eq!(
        bytes,
        native_continuation_prefix_bytes(&different_map_insertion_order, 2)
            .expect("build prefix with different map insertion order")
    );

    let mut reserved_only = request.clone();
    reserved_only.extra = object_map(
        false,
        &[
            (THINKING_DISPLAY_KEY, json!({"display": "excluded"})),
            (PROVIDER_CONTINUATION_KEY, json!({"native": "excluded"})),
            (TOOL_PRESENTATION_KEY, json!({"version": 1, "execution_id": "excluded"})),
        ],
    );
    let reserved_only_bytes = native_continuation_prefix_bytes(&reserved_only, 2)
        .expect("reserved-only request extras are omitted");
    let reserved_only_projection: Value =
        serde_json::from_slice(&reserved_only_bytes[DOMAIN.len()..])
            .expect("deserialize canonical request projection");
    assert!(reserved_only_projection.get("extra").is_none());
    assert_eq!(
        reserved_only_projection["messages"][0]["extra"]["a"]["nested"]["a"],
        json!(true)
    );

    let mut ignored_changes = request.clone();
    ignored_changes.timeout_ms = Some(900);
    ignored_changes.streaming_timeout_ms = Some(901);
    ignored_changes.max_retries = Some(90);
    ignored_changes
        .extra
        .insert(THINKING_DISPLAY_KEY.to_string(), json!({"changed": true}));
    ignored_changes
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), json!({"changed": true}));
    ignored_changes
        .extra
        .insert(TOOL_PRESENTATION_KEY.to_string(), json!({"changed": true}));
    ignored_changes.messages[0].timestamp_ms = 901;
    ignored_changes.messages[1].timestamp_ms = 902;
    ignored_changes.messages[2] = DialogMessage::assistant("changed outside prefix", Vec::new(), 903);
    ignored_changes.messages[0]
        .extra
        .insert(THINKING_DISPLAY_KEY.to_string(), json!("changed display"));
    ignored_changes.messages[0]
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), json!({"changed": true}));
    ignored_changes.messages[0]
        .extra
        .insert(TOOL_PRESENTATION_KEY.to_string(), json!({"changed": true}));
    assert_eq!(
        bytes,
        native_continuation_prefix_bytes(&ignored_changes, 2)
            .expect("transient changes do not affect the preimage")
    );

    let mut changed_error_marker = request.clone();
    changed_error_marker.messages[1]
        .extra
        .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!(false));
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_error_marker, 2)
            .expect("tool-result marker participates in the preimage")
    );

    let mut changed_array_order = request.clone();
    changed_array_order.messages[0].tool_calls[0]
        .arguments
        .insert("z".to_string(), json!([1, 2]));
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_array_order, 2)
            .expect("array order participates in the preimage")
    );

    let mut changed_tool_call_order = request.clone();
    changed_tool_call_order.messages[0].tool_calls.swap(0, 1);
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_tool_call_order, 2)
            .expect("tool-call order participates in the preimage")
    );

    let mut changed_parameter_order = request.clone();
    changed_parameter_order.tools[0].parameters.swap(0, 1);
    assert_ne!(
        bytes,
        native_continuation_prefix_bytes(&changed_parameter_order, 2)
            .expect("tool parameter order participates in the preimage")
    );

    let prefix_len = request.messages.len() + 1;
    assert!(matches!(
        native_continuation_prefix_bytes(&request, prefix_len),
        Err(NativeContinuationPrefixError::PrefixLengthOutOfRange {
            prefix_len: actual_prefix_len,
            message_count: 3
        }) if actual_prefix_len == prefix_len
    ));

}

#[test]
fn volatile_tail_marker_and_suffix_are_excluded_from_continuation_prefixes() {
    assert_eq!(VOLATILE_TAIL_KEY, "volatile_tail_v1");

    let canonical = prefix_request(false);
    let mut with_tail = canonical.clone();
    let mut tail = DialogMessage::system("volatile notice", 900);
    assert!(tail.id.is_none());
    tail.extra.insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
    tail.extra.insert("fact".to_string(), json!("visible"));
    with_tail.messages.push(tail.clone());

    let canonical_prefix = native_continuation_prefix_bytes(&canonical, 2).unwrap();
    let tail_prefix = native_continuation_prefix_bytes(&with_tail, 2).unwrap();
    assert_eq!(
        canonical_prefix, tail_prefix,
        "volatile tail entries after the canonical prefix never enter continuation bytes"
    );
    let rendered = String::from_utf8_lossy(&tail_prefix);
    assert!(!rendered.contains(VOLATILE_TAIL_KEY));
    assert!(!rendered.contains("volatile notice"));

    let layer = json!({
        "version": 1,
        "provider": "provider.example",
        "model": "model-x",
        "dialect": "openai_responses",
        "scope": "scope-1",
        "source_prefix": "a".repeat(64),
        "payload": [],
    });
    let mut canonical_compact = canonical.clone();
    canonical_compact
        .extra
        .insert(NATIVE_COMPACTION_KEY.to_string(), layer.clone());
    let mut tail_compact = with_tail.clone();
    tail_compact
        .extra
        .insert(NATIVE_COMPACTION_KEY.to_string(), layer);
    assert_eq!(
        native_continuation_replay_prefix_bytes(&canonical_compact, 2).unwrap(),
        native_continuation_replay_prefix_bytes(&tail_compact, 2).unwrap()
    );

    let encoded = serde_json::to_value(&tail).expect("serialize volatile tail entry");
    assert_eq!(encoded["extra"][VOLATILE_TAIL_KEY], json!(true));
    let roundtrip: DialogMessage =
        serde_json::from_value(encoded).expect("deserialize volatile tail entry");
    assert_eq!(roundtrip, tail);
}
