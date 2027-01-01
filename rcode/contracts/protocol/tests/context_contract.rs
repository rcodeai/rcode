//! Focused shared context contracts (`PROTO-API-01`, `PROTO-API-05`, `PROTO-API-14`).
use std::collections::BTreeMap;
use rcode_protocol::*;
use serde_json::{json, Map};

#[test]
fn preset_resolution_is_ordered_deduplicated_and_rejects_alias_recursion() {
    let presets = ModelPresets::new(BTreeMap::from([("fast".into(), vec![
        "p/one:default".into(), "p/two:low".into(), "p/one:auto".into(),
    ])])).unwrap();
    let resolved = presets.resolve("@fast").unwrap();
    assert_eq!(ModelSpec::format_list(&resolved), "p/one:default,p/two:low");
    assert_eq!(presets.resolve("p/three:default").unwrap().len(), 1);
    assert!(presets.resolve("@missing").is_err());
    assert!(ModelPresets::new(BTreeMap::from([("bad".into(), vec!["@fast".into()])])).is_err());
    assert!(ModelPresets::new(BTreeMap::from([("bad".into(), vec![])])).is_err());
    assert!(ModelSpec::parse("@fast/model:default").is_err());
}

#[test]
fn image_metadata_roundtrips_and_changes_prefix_without_debug_disclosure() {
    let image = ImageAttachment { mime_type: "image/png".into(), data_base64: "cHJpdmF0ZQ==".into() };
    let result = ToolCallResult { call_id: "call".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: vec![image.clone()] };
    let message = DialogMessage::tool_result(&result, 1);
    assert_eq!(message.extra[IMAGE_ATTACHMENTS_KEY], json!({"version":1,"images":[image]}));
    assert!(!format!("{message:?} {result:?}").contains("cHJpdmF0ZQ=="));
    let mut request = LlmRequest { provider: "p".into(), model: "m".into(), system_prompt: None, messages: vec![message], tools: vec![], temperature: None, max_tokens: None, timeout_ms: None, streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Map::new(), native_tool_appends: Vec::new() };
    let with_image = native_continuation_prefix_bytes(&request, 1).unwrap();
    request.messages[0].extra.remove(IMAGE_ATTACHMENTS_KEY);
    assert_ne!(with_image, native_continuation_prefix_bytes(&request, 1).unwrap());
    assert!(serde_json::from_value::<ImageAttachments>(json!({"version":1,"images":[],"unknown":true})).is_err());
}

#[test]
fn image_bytes_clone_shares_storage_and_roundtrips_wire() {
    let input = ImageInput::Bytes { mime_type: None, bytes: vec![1, 2, 3].into() };
    let cloned = input.clone();
    if let (ImageInput::Bytes { bytes: a, .. }, ImageInput::Bytes { bytes: b, .. }) = (&input, &cloned) {
        assert!(std::sync::Arc::ptr_eq(a, b));
    } else {
        panic!("expected byte inputs");
    }
    let wire = serde_json::to_value(&input).unwrap();
    assert_eq!(wire, json!({"bytes": {"mime_type": null, "bytes": [1, 2, 3]}}));
    assert_eq!(serde_json::from_value::<ImageInput>(wire).unwrap(), input);
}
#[test]
fn model_patch_variants_roundtrip() {
    let tail = vec![ModelSpec::parse("p/m:default").unwrap()];
    for patch in [ModelFieldPatch::Prepend(tail.clone()), ModelFieldPatch::PrependReset(tail.clone()), ModelFieldPatch::SetResolved(tail.clone())] {
        let wire = serde_json::to_value(&patch).unwrap();
        assert_eq!(serde_json::from_value::<ModelFieldPatch<Vec<ModelSpec>>>(wire).unwrap(), patch);
    }
}


#[test]
fn native_compaction_debug_redacts_opaque_state_and_overflow_is_not_generic_retry() {
    let native = NativeCompaction { version: 1, provider: "p".into(), model: "m".into(), dialect: NativeContinuationDialect::OpenaiResponses, scope: "s".into(), source_prefix: "private-prefix".into(), payload: json!("private-payload") };
    let debug = format!("{native:?}");
    assert!(!debug.contains("private-prefix"));
    assert!(!debug.contains("private-payload"));
    assert!(!InvocationRetryPolicy::default().matches(&ProviderFailure::ContextOverflow));
}
