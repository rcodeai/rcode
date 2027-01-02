//! Image attachment validation and provider wire projections (PROTO-API-01, LLM-API-03).

use rcode_core::{CoreResult, Scope};
use rcode_protocol::{DialogMessage, ImageAttachment, ImageAttachments, LlmRequest, ProviderRegistry, Role, IMAGE_ATTACHMENTS_KEY};
use serde_json::{json, Value};

use crate::external;

pub(crate) fn attachments(message: &DialogMessage) -> CoreResult<Vec<ImageAttachment>> {
    let Some(value) = message.extra.get(IMAGE_ATTACHMENTS_KEY) else { return Ok(Vec::new()); };
    if !matches!(message.role, Role::User | Role::Tool) {
        return Err(external("image attachments are only valid on user and tool messages"));
    }
    let envelope: ImageAttachments = serde_json::from_value(value.clone())
        .map_err(|_| external("malformed image attachments"))?;
    if envelope.version != 1 || envelope.images.is_empty() || envelope.images.iter().any(|image| {
        !matches!(image.mime_type.as_str(), "image/png" | "image/jpeg" | "image/webp" | "image/gif")
            || !valid_base64(&image.data_base64)
    }) {
        return Err(external("malformed or unsupported image attachments"));
    }
    Ok(envelope.images)
}

fn valid_base64(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() % 4 != 0 { return false; }
    let digit = |byte: u8| -> Option<u8> { match byte {
        b'A'..=b'Z' => Some(byte - b'A'), b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52), b'+' => Some(62), b'/' => Some(63), _ => None,
    }};
    for (index, chunk) in bytes.chunks_exact(4).enumerate() {
        let last = index + 1 == bytes.len() / 4;
        let (Some(_), Some(b)) = (digit(chunk[0]), digit(chunk[1])) else { return false; };
        if chunk[2] == b'=' { if !last || chunk[3] != b'=' || b & 15 != 0 { return false; } }
        else if let Some(c) = digit(chunk[2]) {
            if chunk[3] == b'=' { if !last || c & 3 != 0 { return false; } }
            else if digit(chunk[3]).is_none() { return false; }
        } else { return false; }
    }
    true
}

pub(crate) fn validate_vision(scope: &Scope, req: &LlmRequest, provider: &str) -> CoreResult<()> {
    let has_images = req.messages.iter().any(|message| message.extra.contains_key(IMAGE_ATTACHMENTS_KEY));
    if has_images && scope.service::<ProviderRegistry>().is_some_and(|registry| {
        registry.model_catalog_snapshot().providers.iter().find(|row| row.provider_id == provider)
            .and_then(|row| row.models.iter().find(|model| model.id == req.model))
            .is_some_and(|model| model.vision == Some(false))
    }) { return Err(external("selected model does not support image input")); }
    Ok(())
}

pub(crate) fn data_url(image: &ImageAttachment) -> String {
    format!("data:{};base64,{}", image.mime_type, image.data_base64)
}

pub(crate) fn anthropic_block(image: &ImageAttachment) -> Value {
    json!({"type":"image", "source":{"type":"base64", "media_type":image.mime_type, "data":image.data_base64}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_image_envelopes_fail_closed() {
        let mut message = DialogMessage::user("text", 1);
        for envelope in [
            json!({"version": 2, "images": [{"mime_type": "image/png", "data_base64": "YWJj"}]}),
            json!({"version": 1, "images": []}),
            json!({"version": 1, "images": [{"mime_type": "image/bmp", "data_base64": "YWJj"}]}),
            json!({"version": 1, "images": [{"mime_type": "image/png", "data_base64": "YQ="}]}),
            json!({"version": 1, "images": [{"mime_type": "image/png", "data_base64": "YR=="}]}),
        ] {
            message.extra.insert(IMAGE_ATTACHMENTS_KEY.into(), envelope);
            assert!(attachments(&message).is_err());
        }
        message.extra.insert(
            IMAGE_ATTACHMENTS_KEY.into(),
            json!({"version": 1, "images": [{"mime_type": "image/gif", "data_base64": "YWJj"}]}),
        );
        let gif = attachments(&message).expect("canonical static gif attachment is accepted");
        assert_eq!(gif.len(), 1);
        assert_eq!(gif[0].mime_type, "image/gif");
    }
}
