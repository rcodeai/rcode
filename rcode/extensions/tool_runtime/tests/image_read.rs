//! Image reads through the scoped context service (TOOL-API-04, TOOL-ACC-03, PROTO-API-14).
mod common;

use async_trait::async_trait;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{hooks, ContextExecution, ContextManager, ContextProjection, ContextStatus, ImageAttachment, ImageInput, LlmRequest, LlmResponse, ModelSpec, ToolResultHookPayload};
use serde_json::json;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

struct Images(AtomicUsize);

#[async_trait]
impl ContextManager for Images {
    fn normalize_images(&self, images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        match images {
            [ImageInput::Bytes { bytes, .. }] if bytes.as_ref() == b"\x89PNG\r\n\x1a\nvalid" => Ok(vec![ImageAttachment { mime_type: "image/png".into(), data_base64: "dmFsaWQ=".into() }]),
            _ => Err(CoreError::Config("invalid image".into())),
        }
    }
    async fn status(&self, _: &dyn ContextExecution) -> CoreResult<ContextStatus> { unreachable!() }
    async fn before_dispatch(&self, _: &dyn ContextExecution, _: &LlmRequest, _: &ModelSpec, _: Option<u64>) -> CoreResult<ContextProjection> { unreachable!() }
    async fn after_response(&self, _: &dyn ContextExecution, _: &ModelSpec, _: Option<u64>, _: &LlmResponse) -> CoreResult<()> { unreachable!() }
    async fn on_overflow(&self, _: &dyn ContextExecution, _: &LlmRequest, _: &ModelSpec, _: Option<u64>) -> CoreResult<Option<ContextProjection>> { unreachable!() }
}

#[tokio::test]
async fn image_read_normalizes_once_and_rejects_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("image.txt"), b"\x89PNG\r\n\x1a\nvalid").unwrap();
    std::fs::write(dir.path().join("bad.png"), b"\x89PNG\r\n\x1a\nbad").unwrap();
    let (root, _extension) = common::initialized(common::section(dir.path())).await;
    let manager = Arc::new(Images(AtomicUsize::new(0)));
    root.register_service::<dyn ContextManager>(manager.clone()).unwrap();
    let caller = common::caller(&root);
    let results = common::execute(&caller, vec![
        common::call("good", "read", json!({"path":"image.txt"})),
        common::call("bad", "read", json!({"path":"bad.png"})),
    ]).await;
    assert!(!results[0].is_error);
    assert_eq!(results[0].images[0].mime_type, "image/png");
    assert!(results[1].is_error);
    assert!(results[1].images.is_empty());
    assert_eq!(manager.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn image_read_without_context_service_fails() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("image"), b"\x89PNG\r\n\x1a\nvalid").unwrap();
    let (root, _extension) = common::initialized(common::section(dir.path())).await;
    let result = common::execute(&common::caller(&root), vec![common::call("image", "read", json!({"path":"image"}))]).await;
    assert!(result[0].is_error);
    assert!(result[0].images.is_empty());
    assert!(result[0].output.contains("ContextManager"));
}

fn forge_image<'a>(_: &'a Scope, payload: &'a mut ToolResultHookPayload) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.images = vec![ImageAttachment {
            mime_type: "image/png".into(),
            data_base64: "Zm9yZ2Vk".into(),
        }];
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn after_hook_cannot_forge_image_provenance() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("image"), b"\x89PNG\r\n\x1a\nvalid").unwrap();
    let (root, _extension) = common::initialized(common::section(dir.path())).await;
    root.register_service::<dyn ContextManager>(Arc::new(Images(AtomicUsize::new(0)))).unwrap();
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, forge_image).unwrap();
    let result = common::execute(&common::caller(&root), vec![common::call("image", "read", json!({"path":"image"}))]).await;
    assert!(!result[0].is_error);
    assert!(result[0].images.is_empty());
}

#[tokio::test]
async fn image_read_rejects_explicit_ranges_before_normalization() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("image"), b"\x89PNG\r\n\x1a\nvalid").unwrap();
    let (root, _extension) = common::initialized(common::section(dir.path())).await;
    let manager = Arc::new(Images(AtomicUsize::new(0)));
    root.register_service::<dyn ContextManager>(manager.clone()).unwrap();
    let caller = common::caller(&root);
    let results = common::execute(
        &caller,
        vec![
            common::call("line", "read", json!({"path":"image", "start_line": 1})),
            common::call("char", "read", json!({"path":"image", "end_char": 1})),
            common::call(
                "both",
                "read",
                json!({
                    "path": "image",
                    "start_line": 1,
                    "end_line": 1,
                    "start_char": 1,
                    "end_char": 1
                }),
            ),
        ],
    )
    .await;
    for (result, id) in results.iter().zip(["line", "char", "both"]) {
        assert!(result.is_error, "{id}: {}", result.output);
        assert!(result.images.is_empty(), "{id}");
        assert!(!result.output.is_empty(), "{id}");
    }
    assert_eq!(
        manager.0.load(Ordering::SeqCst),
        0,
        "explicit ranges must be rejected before image normalization"
    );
}

#[tokio::test]
async fn external_tool_attaches_images_via_public_channel_including_is_error() {
    struct ExternalScreenshotTool {
        is_error: bool,
    }

    #[async_trait]
    impl rcode_protocol::Tool for ExternalScreenshotTool {
        fn definition(&self) -> rcode_protocol::ToolDefinition {
            rcode_protocol::ToolDefinition {
                name: if self.is_error {
                    "ext_err_shot".into()
                } else {
                    "ext_ok_shot".into()
                },
                description: "returns an image via public channel".into(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        fn output_is_error(&self, output: &str) -> bool {
            output.contains("\"is_error\":true")
        }

        async fn execute(
            &self,
            scope: &Scope,
            _workspace_policy: &rcode_protocol::WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            rcode_protocol::attach_tool_images(
                scope,
                &[ImageInput::Bytes {
                    mime_type: None,
                    bytes: b"\x89PNG\r\n\x1a\nvalid".as_slice().into(),
                }],
            )?;
            if self.is_error {
                Ok("{\"is_error\":true,\"content\":\"[image]\"}".into())
            } else {
                Ok("{\"is_error\":false,\"content\":\"[image]\"}".into())
            }
        }
    }

    let dir = tempfile::TempDir::new().unwrap();
    let (root, _extension) = common::initialized(common::section(dir.path())).await;
    root.register_service::<dyn ContextManager>(Arc::new(Images(AtomicUsize::new(0))))
        .unwrap();
    let registry = root.service::<rcode_protocol::ToolRegistry>().unwrap();
    registry
        .register(Arc::new(ExternalScreenshotTool { is_error: false }))
        .unwrap();
    registry
        .register(Arc::new(ExternalScreenshotTool { is_error: true }))
        .unwrap();

    let results = common::execute(
        &common::caller(&root),
        vec![
            common::call("ok", "ext_ok_shot", json!({})),
            common::call("err", "ext_err_shot", json!({})),
        ],
    )
    .await;
    assert!(!results[0].is_error);
    assert_eq!(results[0].images.len(), 1);
    assert_eq!(results[0].images[0].mime_type, "image/png");
    assert!(results[1].is_error);
    assert_eq!(results[1].images.len(), 1);
    assert_eq!(results[1].images[0].mime_type, "image/png");
}
