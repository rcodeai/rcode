//! Safe model-list projection (`LLM-API-05`, `PROTO-API-05`).
#[cfg(feature = "anthropic")]
use super::WireClient;
use crate::external;
use rcode_core::CoreResult;
#[cfg(feature = "anthropic")]
use rcode_core::Scope;
use rcode_protocol::{ProviderModelInfo, ThinkingLevel};
use serde_json::Value;
use std::collections::HashSet;

/// Parses the safe OpenAI-compatible model-list fields (`LLM-API-05`).
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub(crate) fn parse_openai_model_list(provider_id: &str, bytes: &[u8]) -> CoreResult<Vec<ProviderModelInfo>> {
    let value = parse_json(provider_id, bytes)?;
    let data = value
        .as_object()
        .and_then(|object| object.get("data"))
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_listing(provider_id, "missing model data"))?;
    parse_models(provider_id, data, false)
}

#[cfg(feature = "anthropic")]
/// Pages the Anthropic model list with `after_id` under one provider deadline.
pub(crate) async fn list_anthropic_models(
    wire: &WireClient,
    scope: &Scope,
    credential: &super::DiscoveryCredential,
) -> CoreResult<Vec<ProviderModelInfo>> {
    wire.with_model_listing_deadline(async {
        let mut models = Vec::new();
        let mut seen_ids = HashSet::new();
        let mut seen_cursors = HashSet::new();
        let mut after_id = None;

        loop {
            let bytes = wire
                .get_model_listing_page(scope, after_id.as_deref(), credential)
                .await?;
            let page = parse_anthropic_model_page(wire.provider_id(), &bytes)?;
            wire.validate_discovered_models(&page.models, credential)?;
            let page_is_empty = page.models.is_empty();
            for model in page.models {
                if seen_ids.insert(model.id.clone()) {
                    models.push(model);
                }
            }
            if !page.has_more {
                return Ok(models);
            }

            let next_id = page
                .last_id
                .ok_or_else(|| invalid_listing(wire.provider_id(), "missing pagination cursor"))?;
            if page_is_empty
                || after_id.as_deref() == Some(next_id.as_str())
                || !seen_cursors.insert(next_id.clone())
            {
                return Err(invalid_listing(wire.provider_id(), "invalid pagination cursor"));
            }
            after_id = Some(next_id);
        }
    })
    .await
}

#[cfg(feature = "anthropic")]
struct AnthropicModelPage {
    models: Vec<ProviderModelInfo>,
    has_more: bool,
    last_id: Option<String>,
}

#[cfg(feature = "anthropic")]
fn parse_anthropic_model_page(provider_id: &str, bytes: &[u8]) -> CoreResult<AnthropicModelPage> {
    let value = parse_json(provider_id, bytes)?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_listing(provider_id, "invalid response shape"))?;
    let data = object
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_listing(provider_id, "missing model data"))?;
    let has_more = object
        .get("has_more")
        .and_then(Value::as_bool)
        .ok_or_else(|| invalid_listing(provider_id, "missing pagination status"))?;
    let last_id = if has_more {
        let id = object
            .get("last_id")
            .and_then(Value::as_str)
            .filter(|id| valid_model_id(id))
            .ok_or_else(|| invalid_listing(provider_id, "missing pagination cursor"))?;
        Some(id.to_string())
    } else {
        None
    };
    let models = parse_models(provider_id, data, true)?;
    Ok(AnthropicModelPage {
        models,
        has_more,
        last_id,
    })
}

fn parse_json(provider_id: &str, bytes: &[u8]) -> CoreResult<Value> {
    serde_json::from_slice(bytes)
        .map_err(|_| invalid_listing(provider_id, "invalid response JSON"))
}

fn parse_models(
    provider_id: &str,
    data: &[Value],
    include_display_name: bool,
) -> CoreResult<Vec<ProviderModelInfo>> {
    let mut models = Vec::with_capacity(data.len());
    let mut seen = HashSet::with_capacity(data.len());
    for item in data {
        let object = item
            .as_object()
            .ok_or_else(|| invalid_listing(provider_id, "invalid model entry"))?;
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| valid_model_id(id))
            .ok_or_else(|| invalid_listing(provider_id, "invalid model identifier"))?;
        if !seen.insert(id) {
            continue;
        }
        let display_name = if include_display_name {
            match object.get("display_name") {
                None | Some(Value::Null) => None,
                Some(Value::String(name)) if valid_display_name(name) => Some(name.clone()),
                _ => return Err(invalid_listing(provider_id, "invalid model display name")),
            }
        } else {
            None
        };
        let thinking_levels = parse_thinking_levels(object.get("thinking_levels"));
        models.push(ProviderModelInfo {
            id: id.to_string(),
            display_name,
            context_window: object.get("context_window").and_then(Value::as_u64).filter(|value| *value > 0),
            max_output_tokens: None,
            thinking_levels,
            vision: None,
            tool_calling: None,
        });
    }
    Ok(models)
}

fn parse_thinking_levels(value: Option<&Value>) -> Option<Vec<ThinkingLevel>> {
    let levels = value?.as_array()?;
    let mut parsed = Vec::new();
    for value in levels {
        let Some(token) = value.as_str() else {
            continue;
        };
        if matches!(token, "default" | "auto") {
            continue;
        }
        let Some(level) = ThinkingLevel::parse(token) else {
            continue;
        };
        if !parsed.contains(&level) {
            parsed.push(level);
        }
    }
    (!parsed.is_empty()).then_some(parsed)
}

fn valid_model_id(id: &str) -> bool {
    !id.trim().is_empty() && !id.chars().any(char::is_control)
}

fn valid_display_name(name: &str) -> bool {
    !name.trim().is_empty() && !name.chars().any(char::is_control)
}

fn invalid_listing(provider_id: &str, reason: &str) -> rcode_core::CoreError {
    external(format!("provider '{provider_id}' returned an invalid model listing: {reason}"))
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    pub(crate) struct CapturedRequest {
        pub(crate) method: String,
        pub(crate) target: String,
        pub(crate) headers: HashMap<String, String>,
    }

    pub(crate) async fn model_server(
        responses: Vec<String>,
    ) -> (String, JoinHandle<Vec<CapturedRequest>>) {
        model_server_with_status(
            responses
                .into_iter()
                .map(|body| (200, body))
                .collect(),
        )
        .await
    }

    pub(crate) async fn model_server_with_status(
        responses: Vec<(u16, String)>,
    ) -> (String, JoinHandle<Vec<CapturedRequest>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let address = listener.local_addr().expect("read loopback address");
        let server = tokio::spawn(async move {
            let mut requests = Vec::with_capacity(responses.len());
            for (status, body) in responses {
                let (stream, _) = listener.accept().await.expect("accept loopback request");
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.expect("read request line");
                let mut parts = line.split_whitespace();
                let method = parts.next().expect("request method").to_string();
                let target = parts.next().expect("request target").to_string();
                let mut headers = HashMap::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.expect("read request header");
                    if line.trim().is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
                    }
                }
                requests.push(CapturedRequest {
                    method,
                    target,
                    headers,
                });
                let mut stream: TcpStream = reader.into_inner();
                let reason = match status {
                    200 => "OK",
                    302 => "Found",
                    401 => "Unauthorized",
                    503 => "Service Unavailable",
                    _ => "Test Status",
                };
                let location = if status == 302 {
                    "Location: /redirect\r\n"
                } else {
                    ""
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\n{location}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream
                    .write_all(response.as_bytes())
                    .await
                    .expect("write response headers");
                stream
                    .write_all(body.as_bytes())
                    .await
                    .expect("write response body");
                stream.shutdown().await.expect("close response stream");
            }
            requests
        });
        (format!("http://{address}/v1"), server)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    use rcode_core::CoreError;
    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    #[test]
    fn openai_listing_projects_safe_model_fields() {
        let models = parse_openai_model_list(
            "openai",
            br#"{"data":[{"id":"gpt-example","display_name":"untrusted","context_window":1234,"tool_calling":true,"future_field":"ignored"}]}"#,
        )
        .expect("parse model list");
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "gpt-example");
        assert_eq!(models[0].display_name, None);
        assert_eq!(models[0].context_window, Some(1234));
        assert_eq!(models[0].max_output_tokens, None);
        assert_eq!(models[0].thinking_levels, None);
        assert_eq!(models[0].vision, None);
        assert_eq!(models[0].tool_calling, None);
    }

    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    #[test]
    fn openai_listing_preserves_explicit_thinking_levels() {
        let models = parse_openai_model_list(
            "openai",
            br#"{"data":[{"id":"gpt-example","thinking_levels":["low","custom-effort","low","high","default","auto",3,"bad:token"],"display_name":"ignored","context_window":1234,"tool_calling":true}]}"#,
        )
        .expect("parse model list");
        assert_eq!(
            models[0].thinking_levels,
            Some(vec![
                ThinkingLevel::Low,
                ThinkingLevel::Custom("custom-effort".to_string()),
                ThinkingLevel::High,
            ])
        );
        assert_eq!(models[0].display_name, None);
        assert_eq!(models[0].context_window, Some(1234));
        assert_eq!(models[0].tool_calling, None);
    }

    // Spec: LLM-API-05
    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    #[test]
    fn listing_uses_only_positive_u64_context_windows() {
        let models = parse_openai_model_list("openai", br#"{"data":[{"id":"valid","context_window":18446744073709551615},{"id":"missing"},{"id":"zero","context_window":0},{"id":"negative","context_window":-1},{"id":"float","context_window":1.5},{"id":"text","context_window":"42"},{"id":"overflow","context_window":18446744073709551616}]}"#).unwrap();
        assert_eq!(models[0].context_window, Some(u64::MAX));
        for model in &models[1..] { assert_eq!(model.context_window, None, "{}", model.id); }
    }

    #[cfg(feature = "anthropic")]
    #[test]
    fn anthropic_listing_preserves_explicit_thinking_levels() {
        let page = parse_anthropic_model_page(
            "anthropic",
            br#"{"data":[{"id":"claude-example","display_name":"Claude","thinking_levels":["custom-mode","medium","custom-mode"]}],"has_more":false}"#,
        )
        .expect("parse Anthropic model page");
        assert_eq!(
            page.models[0].thinking_levels,
            Some(vec![
                ThinkingLevel::Custom("custom-mode".to_string()),
                ThinkingLevel::Medium,
            ])
        );
        assert_eq!(page.models[0].display_name.as_deref(), Some("Claude"));
    }

    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    #[test]
    fn malformed_or_unusable_thinking_levels_convey_no_information() {
        let models = parse_openai_model_list(
            "openai",
            br#"{"data":[{"id":"missing"},{"id":"null","thinking_levels":null},{"id":"malformed","thinking_levels":"low"},{"id":"empty","thinking_levels":[]},{"id":"aliases","thinking_levels":["default","auto"]},{"id":"invalid","thinking_levels":["bad:token","bad,token","bad token","\u0007"]},{"id":"mixed","thinking_levels":["default",3,"custom-mode","auto","custom-mode"]}]}"#,
        )
        .expect("parse model list");

        for model in &models[..6] {
            assert_eq!(model.thinking_levels, None, "model {}", model.id);
        }
        assert_eq!(
            models[6].thinking_levels,
            Some(vec![ThinkingLevel::Custom("custom-mode".to_string())])
        );
    }


    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    #[test]
    fn empty_model_list_is_success_and_malformed_list_is_failure() {
        assert!(parse_openai_model_list("openai", br#"{"data":[]}"#)
            .expect("parse empty model list")
            .is_empty());
        assert!(matches!(
            parse_openai_model_list("openai", br#"{"unexpected":[]}"#),
            Err(CoreError::External { .. })
        ));
    }

    #[cfg(feature = "anthropic")]
    #[test]
    fn anthropic_pagination_requires_a_valid_cursor() {
        assert!(matches!(
            parse_anthropic_model_page(
                "anthropic",
                br#"{"data":[{"id":"claude-example"}],"has_more":true}"#
            ),
            Err(CoreError::External { .. })
        ));
    }
}

