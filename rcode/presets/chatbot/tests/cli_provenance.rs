mod common;

use common::{MockProvider, ProviderPlugin};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{ConfigDocument, EngineBuilder, ExtensionRegistry, HookOutcome, ScopeFilter};
use rcode_data_store::DataRoot;
use rcode_frontend_cli::{CliIo, FrontendCliExtension};
use rcode_protocol::{
    hooks, topics, DataStore, FrontendOutputDisplayEvent, ToolRegistry,
    TurnCompletionStatus,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const PROVIDER_ID: &str = "chatbot-provenance-provider";
const ASSISTANT_RESPONSE: &str = "ASSISTANT_RESPONSE_SENTINEL";
const FINAL_ASSISTANT_RESPONSE: &str = "ASSISTANT_FINAL_SENTINEL";
const RENDERED_DISPLAY_SENTINEL: &str = "RENDERED_DISPLAY_SENTINEL";
const MANAGED_CREDENTIAL_SENTINEL: &str = "MANAGED_CREDENTIAL_SENTINEL";
const RAW_CONFIG_SENTINEL: &str = "RAW_CONFIG_SENTINEL";
const USER_INPUT_SENTINEL: &str = "USER_INPUT_SENTINEL sk-provenance-test";
const PROMPT: &str = "rcode> ";
const WAIT: Duration = Duration::from_secs(5);

fn initial_config(data_dir: &Path, history_file: &Path) -> ConfigDocument {
    let agent_runtime = AgentRuntimeConfig {
        default_provider: PROVIDER_ID.to_string(),
        default_model: "chatbot-provenance-model".to_string(),
        stream_responses: true,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize complete agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy()
        }),
    );
    config.insert(
        "frontend".to_string(),
        serde_json::json!({"cli": {"history_file": history_file.to_string_lossy()}}),
    );
    config.insert(
        "llm_providers".to_string(),
        serde_json::json!({
            "providers": {
                "provenance-fixture": {
                    "kind": "openai",
                    "api_key_env": "CHATBOT_TEST_MANAGED_API_KEY",
                    "extra_headers": {
                        "X-Managed-Credential": format!("Bearer {MANAGED_CREDENTIAL_SENTINEL}")
                    }
                }
            }
        }),
    );
    config.insert(
        "raw_config_fixture".to_string(),
        serde_json::json!({"document_value": RAW_CONFIG_SENTINEL}),
    );
    config
}

fn collect_files(directory: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(directory).expect("persisted directory is readable") {
        let entry = entry.expect("persisted entry is readable");
        let path = entry.path();
        if entry.file_type().expect("persisted entry type is readable").is_dir() {
            collect_files(&path, files);
        } else if entry.file_type().expect("persisted entry type is readable").is_file() {
            files.push(path);
        }
    }
}

fn contains_bytes(contents: &[u8], needle: &str) -> bool {
    contents
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

async fn read_output(
    mut reader: DuplexStream,
    sender: mpsc::UnboundedSender<Vec<u8>>,
) -> Vec<u8> {
    let mut output = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let read = reader.read(&mut buffer).await.expect("read injected CLI output");
        if read == 0 {
            break;
        }
        output.extend_from_slice(&buffer[..read]);
        let _ = sender.send(buffer[..read].to_vec());
    }
    output
}

async fn wait_for_output(
    receiver: &mut mpsc::UnboundedReceiver<Vec<u8>>,
    observed: &mut String,
    expected: &str,
) {
    tokio::time::timeout(WAIT, async {
        while !observed.contains(expected) {
            let chunk = receiver.recv().await.expect("CLI output stream remains open");
            observed.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await
    .expect("expected CLI output is rendered");
}

async fn send_line(input: &mut DuplexStream, line: &str) {
    input
        .write_all(format!("{line}\n").as_bytes())
        .await
        .expect("write injected CLI input");
    input.flush().await.expect("flush injected CLI input");
}

async fn next_matching_completion(
    receiver: &mut rcode_core::EventReceiver<rcode_protocol::TurnCompletedEvent>,
    turn_id: &rcode_protocol::TurnId,
) -> rcode_protocol::TurnCompletedEvent {
    tokio::time::timeout(WAIT, async {
        loop {
            let event = receiver.recv().await.expect("turn completion channel remains open");
            if &event.payload.turn_id == turn_id {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await
    .expect("agent turn completes")
}

#[tokio::test]
async fn cli_graceful_close_keeps_user_history_and_excludes_rendered_and_managed_data() {
    let temporary = tempfile::tempdir().expect("create unique provenance test directory");
    let data_dir = temporary.path().join("sessions-data");
    let history_file = temporary.path().join("cli-history.jsonl");
    let data_root = temporary.path().join("data-root");
    let data_root_service =
        DataRoot::new(data_root.clone()).expect("validate provenance data root");

    let (input_reader, mut input_writer) = tokio::io::duplex(4096);
    let (output_reader, output_writer) = tokio::io::duplex(4096);
    let io = CliIo {
        input: Box::new(BufReader::new(input_reader)),
        output: Box::new(output_writer),
    };

    let mut provider = MockProvider::new(PROVIDER_ID, FINAL_ASSISTANT_RESPONSE);
    // Reasoning deltas are rendered, but only the final response belongs to conversation history.
    provider.streamed_reasoning = Some(format!("{ASSISTANT_RESPONSE} "));
    let mut registry = ExtensionRegistry::new();
    registry
        .register(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime");
    registry
        .register(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store");
    registry
        .register(Arc::new(rcode_data_store::DataStoreExtension::default()))
        .expect("register data_store");
    registry
        .register(Arc::new(FrontendCliExtension::with_io(io)))
        .expect("register injectable frontend_cli");
    registry
        .register(rcode_observability::create_extension().expect("observability factory"))
        .expect("register observability");
    registry
        .register(Arc::new(ProviderPlugin::new(Arc::new(provider))))
        .expect("register mock provider plugin");

    let engine = EngineBuilder::new()
        .with_registry(registry)
        .expect("install integration extensions")
        .with_initial_config(initial_config(&data_dir, &history_file))
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build provenance integration engine");
    let root = engine.root_scope();
    root.register_service::<DataRoot>(Arc::new(data_root_service))
        .expect("register provenance data root");
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("register tool registry");

    let (display_sender, mut display_receiver) = mpsc::unbounded_channel();
    root.hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
            if payload.is_stream_chunk {
                let _ = display_sender.send(payload.content.clone());
            }
            Box::pin(async { Ok(HookOutcome::Continue) })
        })
        .expect("observe streamed CLI display chunks");

    let mut submitted = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe to CLI submissions");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");
    let engine = Arc::new(engine);
    engine.init().await.expect("initialize engine and data store");
    let data_store = root
        .service::<dyn DataStore>()
        .expect("data store service is registered");
    let activated_root = data_store
        .data_root()
        .expect("data store is activated");
    assert_eq!(activated_root.path(), data_root.as_path());
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });

    let (output_sender, mut output_receiver) = mpsc::unbounded_channel();
    let output_task: JoinHandle<Vec<u8>> = tokio::spawn(read_output(output_reader, output_sender));
    let mut observed_output = String::new();
    wait_for_output(&mut output_receiver, &mut observed_output, PROMPT).await;

    root.event_bus()
        .publish(
            &topics::FRONTEND_OUTPUT_DISPLAY,
            &root,
            "chatbot-provenance-test",
            None,
            FrontendOutputDisplayEvent {
                session_id: None,
                content: RENDERED_DISPLAY_SENTINEL.to_string(),
                is_stream_chunk: false,
            },
        )
        .await
        .expect("publish rendered display notice");
    wait_for_output(
        &mut output_receiver,
        &mut observed_output,
        RENDERED_DISPLAY_SENTINEL,
    )
    .await;

    send_line(&mut input_writer, USER_INPUT_SENTINEL).await;
    let submitted_event = tokio::time::timeout(WAIT, async {
        loop {
            let event = submitted.recv().await.expect("CLI submission channel remains open");
            if event.payload.input == USER_INPUT_SENTINEL {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await
    .expect("CLI submits the user prompt");
    let completion = next_matching_completion(&mut completed, &submitted_event.turn_id).await;
    assert_eq!(completion.status, TurnCompletionStatus::Completed);
    assert_eq!(completion.final_content.as_deref(), Some(FINAL_ASSISTANT_RESPONSE));
    wait_for_output(
        &mut output_receiver,
        &mut observed_output,
        ASSISTANT_RESPONSE,
    )
    .await;
    wait_for_output(
        &mut output_receiver,
        &mut observed_output,
        FINAL_ASSISTANT_RESPONSE,
    )
    .await;

    let mut streamed_display = String::new();
    let mut chunk_count = 0;
    while let Ok(chunk) = display_receiver.try_recv() {
        streamed_display.push_str(&chunk);
        chunk_count += 1;
    }
    assert!(chunk_count >= 4, "reasoning and final response use multiple stream chunks");
    assert_eq!(
        streamed_display,
        format!("{ASSISTANT_RESPONSE} {FINAL_ASSISTANT_RESPONSE}")
    );

    send_line(&mut input_writer, "/exit").await;
    drop(input_writer);
    tokio::time::timeout(WAIT, engine_task)
        .await
        .expect("CLI exit drains and shuts down")
        .expect("engine task joins")
        .expect("engine lifecycle succeeds");
    let output_bytes = tokio::time::timeout(WAIT, output_task)
        .await
        .expect("injected CLI output task exits")
        .expect("output task joins");
    let output = String::from_utf8(output_bytes).expect("CLI output is UTF-8");
    assert!(output.contains(RENDERED_DISPLAY_SENTINEL));
    assert!(output.contains(ASSISTANT_RESPONSE));
    assert!(output.contains(FINAL_ASSISTANT_RESPONSE));

    let session_root = data_dir
        .join("sessions")
        .join(&submitted_event.session_id.0);
    let mut persisted_files = Vec::new();
    collect_files(&session_root, &mut persisted_files);
    collect_files(&data_root.join("shared"), &mut persisted_files);
    collect_files(&data_root.join("local"), &mut persisted_files);
    assert!(
        !persisted_files.is_empty(),
        "graceful close persists session history and any permitted local state"
    );
    for path in &persisted_files {
        let contents = fs::read(path).expect("read persisted artifact");
        for sentinel in [
            ASSISTANT_RESPONSE,
            RENDERED_DISPLAY_SENTINEL,
            MANAGED_CREDENTIAL_SENTINEL,
            RAW_CONFIG_SENTINEL,
        ] {
            assert!(
                !contains_bytes(&contents, sentinel),
                "{} contains {sentinel}",
                path.display()
            );
        }
    }

    let history_path = session_root
        .join("agents")
        .join(format!("{}.agent-0.jsonl", submitted_event.session_id.0));
    let history = fs::read(&history_path).expect("read persisted session history");
    assert!(
        contains_bytes(&history, USER_INPUT_SENTINEL),
        "session history preserves the user input verbatim"
    );
    assert!(
        contains_bytes(&history, FINAL_ASSISTANT_RESPONSE),
        "session history preserves the completed assistant message"
    );
}
