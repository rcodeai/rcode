//! Request-only diagnostic counts for the submitted Protocol request (`PROTO-API-14`).

use std::io::{self, Write};

use rcode_protocol::{ContextRequestCounts, LlmRequest, IMAGE_ATTACHMENTS_KEY};

/// Counts the submitted request without retaining, copying or exposing its contents.
pub(crate) fn request_counts(request: &LlmRequest) -> ContextRequestCounts {
    let mut counts = ContextRequestCounts {
        messages: request.messages.len() as u64,
        tools: request.tools.len() as u64,
        ..ContextRequestCounts::default()
    };

    let mut text_chars = request.system_prompt.as_deref().map_or(0, |text| text.chars().count()) as u64;
    for message in &request.messages {
        text_chars += message.content.chars().count() as u64;
        let Some(images) = message
            .extra
            .get(IMAGE_ATTACHMENTS_KEY)
            .and_then(|envelope| envelope.get("images"))
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        for image in images {
            counts.images += 1;
            counts.image_bytes += image
                .get("data_base64")
                .and_then(serde_json::Value::as_str)
                .map_or(0, str::len) as u64;
        }
    }
    counts.text_chars = text_chars;

    let mut schema = CountingWriter::default();
    for tool in &request.tools {
        let _ = serde_json::to_writer(&mut schema, tool);
    }
    counts.schema_chars = schema.chars;

    counts
}

/// Counts serialized Unicode scalars without allocating the compact JSON document.
#[derive(Default)]
struct CountingWriter {
    chars: u64,
}

impl Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.chars += buf.iter().filter(|byte| **byte & 0xc0 != 0x80).count() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        DialogMessage, ImageAttachment, ImageAttachments, ParamType, ParameterSpec,
        ToolCallResult, ToolDefinition,
    };
    use serde_json::{json, Map};

    fn request(
        messages: Vec<DialogMessage>,
        tools: Vec<ToolDefinition>,
        system_prompt: Option<&str>,
    ) -> LlmRequest {
        LlmRequest {
            provider: "p".into(),
            model: "m".into(),
            system_prompt: system_prompt.map(str::to_string),
            messages,
            tools,
            native_tool_appends: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        }
    }

    fn read_tool() -> ToolDefinition {
        ToolDefinition {
            name: "read".into(),
            description: "Read é 🦀\n\"value\"".into(),
            parameters: vec![ParameterSpec {
                name: "path".into(),
                description: "File path".into(),
                param_type: ParamType::String,
                required: true,
                default: Some(json!("/tmp")),
            }],
            raw_json_schema: Some(json!({
                "type": "object",
                "properties": { "path": { "type": "string", "minLength": 1 } }
            })),
        }
    }

    // Spec: PROTO-API-14
    #[test]
    fn serialized_scalar_count_handles_split_utf8_and_json_escapes() {
        let mut writer = CountingWriter::default();
        let bytes = "aé🦀".as_bytes();
        for byte in bytes {
            writer.write_all(std::slice::from_ref(byte)).unwrap();
        }
        assert_eq!(writer.chars, 3);
        let tool = read_tool();
        let expected = serde_json::to_string(&tool).unwrap().chars().count() as u64;
        let counts = request_counts(&request(vec![], vec![tool], Some("e\u{301}🦀")));
        assert_eq!(counts.text_chars, 3);
        assert_eq!(counts.schema_chars, expected);
    }

    #[test]
    fn schema_and_text_deltas_follow_submitted_request() {
        let base = request(vec![DialogMessage::user("héllo", 1)], vec![], None);
        let counts = request_counts(&base);
        assert_eq!(
            counts,
            ContextRequestCounts {
                messages: 1,
                tools: 0,
                images: 0,
                text_chars: "héllo".chars().count() as u64,
                schema_chars: 0,
                image_bytes: 0,
                ..ContextRequestCounts::default()
            }
        );
        assert_eq!(counts.text_tokens, None);
        assert_eq!(counts.schema_tokens, None);
        assert_eq!(counts.media_tokens, None);
        assert_eq!(counts.output_reserve_tokens, None);

        let mut with_system = request(
            vec![
                DialogMessage::system("rules", 1),
                DialogMessage::user("héllo", 2),
            ],
            vec![read_tool()],
            Some("final system"),
        );
        let counts = request_counts(&with_system);
        let expected_schema = serde_json::to_string(&read_tool()).unwrap().chars().count() as u64;
        assert_eq!(counts.messages, 2);
        assert_eq!(counts.tools, 1);
        assert_eq!(
            counts.text_chars,
            ("final system".chars().count() + "rules".chars().count() + "héllo".chars().count()) as u64
        );
        assert_eq!(counts.schema_chars, expected_schema);

        with_system.tools.push(read_tool());
        let with_two_tools = request_counts(&with_system);
        assert_eq!(with_two_tools.tools, 2);
        assert_eq!(
            with_two_tools.schema_chars,
            expected_schema + expected_schema
        );

        with_system.system_prompt = None;
        let without_prompt = request_counts(&with_system);
        assert_eq!(
            without_prompt.text_chars,
            counts.text_chars - "final system".chars().count() as u64
        );

        let serialized = serde_json::to_string(&counts).unwrap();
        assert!(!serialized.contains("héllo"));
        assert!(!serialized.contains("final system"));
        assert!(!serialized.contains("rules"));
    }

    #[test]
    fn media_deltas_count_encoded_attachment_data_only() {
        let first = ImageAttachment {
            mime_type: "image/png".into(),
            data_base64: "aGVsbG8=".into(),
        };
        let second = ImageAttachment {
            mime_type: "image/jpeg".into(),
            data_base64: "d29ybGQ=".into(),
        };
        let mut user = DialogMessage::user("look", 1);
        user.extra.insert(
            IMAGE_ATTACHMENTS_KEY.into(),
            serde_json::to_value(ImageAttachments {
                version: 1,
                images: vec![first.clone(), second.clone()],
            })
            .unwrap(),
        );
        let result = ToolCallResult {
            call_id: "call".into(),
            name: "read".into(),
            output: "ok".into(),
            is_error: false,
            truncated: false,
            images: vec![second.clone()],
        };
        let tool_message = DialogMessage::tool_result(&result, 2);

        let counts = request_counts(&request(vec![user, tool_message], vec![], None));
        assert_eq!(counts.messages, 2);
        assert_eq!(counts.images, 3);
        assert_eq!(counts.text_tokens, None);
        assert_eq!(counts.schema_tokens, None);
        assert_eq!(counts.media_tokens, None);
        assert_eq!(counts.output_reserve_tokens, None);
        assert_eq!(
            counts.image_bytes,
            (first.data_base64.len() + second.data_base64.len() * 2) as u64
        );
        assert_eq!(
            counts.text_chars,
            ("look".len() + "ok".len()) as u64
        );

        let mut without_images = DialogMessage::tool_result(&result, 2);
        without_images.extra.remove(IMAGE_ATTACHMENTS_KEY);
        let counts = request_counts(&request(vec![without_images], vec![], None));
        assert_eq!(counts.images, 0);
        assert_eq!(counts.image_bytes, 0);
    }
}
