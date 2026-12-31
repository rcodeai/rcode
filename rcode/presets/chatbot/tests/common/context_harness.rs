//! Shared engine, wire-assertion, and oversized-shell artifact recall helpers for the chatbot
//! context wire integration tests. The default libtest target and the standalone managed-shell
//! worker target both include this module; each target uses the subset it executes.

#![allow(dead_code)]

use crate::context_wire;
use crate::provider_plugin::ProviderPlugin;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    ConfigDocument, CoreResult, Engine, EngineBuilder, EventReceiver, Scope, ScopeFilter,
};
use rcode_protocol::{
    topics, AgentId, ImageInput, LlmProvider, OperationContext, OperationIdIssuer, OperationSource,
    Role, SessionController, SessionId, SessionStore, TurnCompletedEvent, TurnCompletionStatus,
    TurnId, TurnSubmittedEvent,
};
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const WAIT: Duration = Duration::from_secs(10);
pub(crate) const ARTIFACT_SHELL_INPUT: &str = "context-wire-artifact-shell-user";
pub(crate) const ARTIFACT_READ_INPUT: &str = "context-wire-artifact-read-user";

pub(crate) async fn bounded<T>(label: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("{label} exceeded the bounded wait"))
}

pub(crate) fn config(data_dir: &Path) -> ConfigDocument {
    let agent_runtime = AgentRuntimeConfig {
        default_provider: context_wire::PROVIDER_ID.to_string(),
        default_model: context_wire::MODEL.to_string(),
        auto_create_session: true,
        stream_responses: true,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize context wire agent_runtime config"),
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
        "context_management".to_string(),
        serde_json::json!({
            "triggers": ["context_overflow"],
            "strategy_order": ["incremental_summary"]
        }),
    );
    config.insert(
        "tool_runtime".to_string(),
        serde_json::json!({
            "workspace_root": data_dir.to_string_lossy().to_string(),
            "default_timeout_ms": 5_000,
            "max_output_chars": 1_024,
            "max_parallel_calls": 1,
            "enable_builtin_fs": true,
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": false
        }),
    );
    config.insert(
        "shell".to_string(),
        serde_json::json!({ "enabled": false }),
    );
    config
}

pub(crate) fn config_with_artifact_shell(data_dir: &Path) -> ConfigDocument {
    let mut config = config(data_dir);
    config.insert(
        "shell".to_string(),
        serde_json::json!({
            "enabled": true,
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "deny",
            "execute_policy": [{
                "kind": "builtin",
                "target": "printf",
                "action": "allow"
            }]
        }),
    );
    config
}

pub(crate) async fn start_engine(
    data_dir: &Path,
    provider: Arc<dyn LlmProvider>,
) -> (Arc<Engine>, tokio::task::JoinHandle<CoreResult<()>>) {
    start_engine_with_config(provider, config(data_dir)).await
}

pub(crate) async fn start_engine_with_config(
    provider: Arc<dyn LlmProvider>,
    config_document: ConfigDocument,
) -> (Arc<Engine>, tokio::task::JoinHandle<CoreResult<()>>) {
    start_engine_with_optional_context(provider, config_document, true).await
}

pub(crate) async fn start_engine_with_optional_context(
    provider: Arc<dyn LlmProvider>,
    config_document: ConfigDocument,
    with_context: bool,
) -> (Arc<Engine>, tokio::task::JoinHandle<CoreResult<()>>) {
    start_engine_with_skills(provider, config_document, with_context, false).await
}

pub(crate) async fn start_engine_with_skills(
    provider: Arc<dyn LlmProvider>,
    config_document: ConfigDocument,
    with_context: bool,
    with_skills: bool,
) -> (Arc<Engine>, tokio::task::JoinHandle<CoreResult<()>>) {
    let builder = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime");
    let builder = if with_context {
        builder.register_arc(
            rcode_context_management::create_extension().expect("context_management factory"),
        ).expect("register context_management")
    } else {
        builder
    };
    let builder = if with_skills {
        builder.register_arc(rcode_skills::create_extension().expect("skills factory"))
            .expect("register skills")
    } else {
        builder
    };
    let engine = builder.register(ProviderPlugin::new(provider))
        .expect("register context wire provider plugin")
        .with_initial_config(config_document)
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build context wire integration engine");
    let engine = Arc::new(engine);
    engine
        .init()
        .await
        .expect("initialize context wire integration engine");
    let run_engine = Arc::clone(&engine);
    let task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });
    (engine, task)
}

pub(crate) async fn stop_engine(root: &Scope, task: tokio::task::JoinHandle<CoreResult<()>>) {
    root.request_shutdown();
    bounded("engine shutdown", task)
        .await
        .expect("engine task joins")
        .expect("engine lifecycle succeeds");
}

pub(crate) async fn submit_turn(
    root: &Scope,
    completed: &mut EventReceiver<TurnCompletedEvent>,
    session_id: &SessionId,
    turn_id: &str,
    input: &str,
    images: Vec<ImageInput>,
) -> TurnCompletedEvent {
    let turn_id = TurnId::new(turn_id);
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            root,
            "chatbot-context-wire-test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                input: input.to_string(),
                images,
                source_frontend: "chatbot-context-wire-test".to_string(),
                source: OperationSource::Internal,
                operation_id: None,
            },
        )
        .await
        .expect("publish context wire turn");
    bounded("context wire turn completion", async {
        loop {
            let event = completed
                .recv()
                .await
                .expect("turn completion channel remains open");
            if event.payload.turn_id == turn_id {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await
}

pub(crate) fn wire_messages(body: &serde_json::Value) -> &Vec<serde_json::Value> {
    body["messages"]
        .as_array()
        .expect("wire request carries a messages array")
}

pub(crate) fn wire_text(message: &serde_json::Value) -> String {
    match &message["content"] {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        other => panic!("unexpected wire message content: {other}"),
    }
}

/// `PROTO-API-16`, `AGT-API-07`, `TOOL-API-03`, `TOOL-API-04`, `TOOL-API-06`,
/// `STR-API-03`, `PBOT-API-01`: a real shell tool call producing oversized output captures the
/// complete text through the runtime-issued private-result grant into JSONL, exposes only a
/// bounded prefix with a leading `artifact://` word-ID hint, and after reopening the same
/// session a real `read` call using existing line bounds recalls the exact tail without a
/// recursive capture or a second read call.
pub(crate) async fn oversized_shell_artifact_hint_persists_across_jsonl_reopen_and_reads_exact_tail() {
    let temporary = tempfile::tempdir().expect("create isolated artifact data directory");
    let data_dir = temporary.path();
    let session_id = SessionId::new("chatbot-context-wire-artifact");
    let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
    let (provider, wire) = context_wire::spawn_artifact();
    let (engine, engine_task) =
        start_engine_with_config(provider.clone(), config_with_artifact_shell(data_dir)).await;
    let root = engine.root_scope();
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to artifact turn completions");

    let shell_turn = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "context-wire-artifact-shell-turn",
        ARTIFACT_SHELL_INPUT,
        Vec::new(),
    )
    .await;
    assert_eq!(shell_turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        shell_turn.final_content.as_deref(),
        Some(context_wire::ARTIFACT_FIRST_FINAL_RESPONSE)
    );

    let requests = wire.requests();
    assert_eq!(
        requests.len(),
        2,
        "expected the shell tool-call root request and the first final root request"
    );
    assert_eq!(requests[0]["stream"].as_bool(), Some(true));
    assert_eq!(requests[1]["stream"].as_bool(), Some(true));
    let first_messages = wire_messages(&requests[0]);
    assert_eq!(first_messages.len(), 2);
    assert_eq!(
        first_messages[0]["role"].as_str(),
        Some("system")
    );
    assert_eq!(first_messages[1]["role"].as_str(), Some("user"));
    assert_eq!(wire_text(&first_messages[1]), ARTIFACT_SHELL_INPUT);
    assert!(requests[0]["tools"]
        .as_array()
        .is_some_and(|tools| tools
            .iter()
            .any(|tool| tool["function"]["name"] == "shell")));

    let shell_messages = wire_messages(&requests[1]);
    let shell_call_message = shell_messages
        .iter()
        .find(|message| message["role"] == "assistant" && message.get("tool_calls").is_some())
        .expect("second root request carries the assistant shell tool call");
    let shell_calls = shell_call_message["tool_calls"]
        .as_array()
        .expect("assistant shell tool_calls array");
    assert_eq!(shell_calls.len(), 1);
    assert_eq!(
        shell_calls[0]["id"].as_str(),
        Some(context_wire::ARTIFACT_SHELL_CALL_ID)
    );
    assert_eq!(shell_calls[0]["function"]["name"].as_str(), Some("shell"));
    let shell_arguments: serde_json::Value = serde_json::from_str(
        shell_calls[0]["function"]["arguments"]
            .as_str()
            .expect("shell tool arguments JSON text"),
    )
    .expect("parse shell tool arguments");
    let expected_command = context_wire::artifact_shell_command();
    assert_eq!(
        shell_arguments["command"].as_str(),
        Some(expected_command.as_str())
    );
    assert_eq!(
        shell_arguments["description"].as_str(),
        Some("Emit deterministic test output")
    );

    let shell_result_message = shell_messages
        .iter()
        .find(|message| {
            message["role"].as_str() == Some("tool")
                && message["tool_call_id"].as_str() == Some(context_wire::ARTIFACT_SHELL_CALL_ID)
        })
        .expect("second root request carries the bounded shell tool result");
    let bounded_output = wire_text(shell_result_message);
    assert!(
        bounded_output.starts_with("artifact://"),
        "oversized shell result starts with the artifact locator hint: {bounded_output}"
    );
    let artifact_id = context_wire::artifact_id_from_text(&bounded_output)
        .expect("artifact locator hint carries a three-word random ID");
    let leading_hint = format!("artifact://{artifact_id} ");
    assert!(bounded_output.starts_with(leading_hint.as_str()));
    assert!(
        bounded_output.contains("tool: shell"),
        "artifact locator hint names the source tool"
    );
    assert!(
        bounded_output.contains("completeness: complete"),
        "artifact locator hint reports complete capture"
    );
    assert!(
        bounded_output.chars().count() <= 1024,
        "bounded shell result stays within max_output_chars"
    );
    assert!(
        bounded_output.contains("context-wire-artifact-line-01"),
        "bounded shell result retains the starting output prefix"
    );
    assert!(
        !bounded_output.contains(context_wire::ARTIFACT_TAIL_LINE),
        "bounded shell result must exclude the unique tail"
    );

    let store = root
        .require_service::<dyn SessionStore>()
        .expect("artifact session store service");
    let lease = bounded(
        "acquire artifact JSONL session lease",
        store.lease_session(&session_id),
    )
    .await
    .expect("acquire artifact JSONL session lease");
    let canonical_after_shell = lease
        .load_messages(&root_agent)
        .await
        .expect("load canonical artifact shell history");
    assert_eq!(canonical_after_shell.len(), 4);
    assert_eq!(canonical_after_shell[0].role, Role::User);
    assert_eq!(canonical_after_shell[0].content, ARTIFACT_SHELL_INPUT);
    assert_eq!(canonical_after_shell[1].role, Role::Assistant);
    assert_eq!(canonical_after_shell[1].tool_calls.len(), 1);
    assert_eq!(
        canonical_after_shell[1].tool_calls[0].name,
        "shell"
    );
    assert_eq!(canonical_after_shell[2].role, Role::Tool);
    assert_eq!(
        canonical_after_shell[2].tool_call_id.as_deref(),
        Some(context_wire::ARTIFACT_SHELL_CALL_ID)
    );
    assert_eq!(canonical_after_shell[2].content, bounded_output);
    assert_eq!(canonical_after_shell[3].role, Role::Assistant);
    assert_eq!(
        canonical_after_shell[3].content,
        context_wire::ARTIFACT_FIRST_FINAL_RESPONSE
    );
    let stored = lease
        .get_private_result(&artifact_id)
        .await
        .expect("load private shell result from JSONL")
        .expect("shell capture persisted a private result");
    assert_eq!(stored.id, artifact_id);
    assert_eq!(stored.agent_id, root_agent);
    assert_eq!(
        stored.execution_id, None,
        "default Auto settled foreground capture records the caller ordinary grant"
    );
    assert_eq!(stored.tool, "shell");
    assert_eq!(stored.text, context_wire::artifact_shell_output());
    assert!(stored.complete);
    lease.release().await.expect("release artifact session lease");
    stop_engine(&root, engine_task).await;

    let (reopened, reopened_task) =
        start_engine_with_config(provider.clone(), config_with_artifact_shell(data_dir)).await;
    let reopened_root = reopened.root_scope();
    let reopened_controller = reopened_root
        .require_service::<dyn SessionController>()
        .expect("reopened artifact session controller service");
    let issuer = reopened_root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    let attached = reopened_controller
        .attach_session(
            OperationContext::new(
                issuer
                    .issue()
                    .expect("issue artifact reopen attach operation id"),
            ),
            &session_id,
        )
        .await
        .expect("attach reopened artifact JSONL session");
    assert_eq!(attached.outcome.session_id, session_id);
    let reopened_store = reopened_root
        .require_service::<dyn SessionStore>()
        .expect("reopened artifact session store service");
    let reopened_lease = bounded(
        "acquire reopened artifact JSONL session lease",
        reopened_store.lease_session(&session_id),
    )
    .await
    .expect("acquire reopened artifact JSONL session lease");
    assert_eq!(
        reopened_lease
            .load_messages(&root_agent)
            .await
            .expect("load reopened artifact canonical history"),
        canonical_after_shell
    );
    let stored_after_reopen = reopened_lease
        .get_private_result(&artifact_id)
        .await
        .expect("load reopened private shell result")
        .expect("JSONL reopen retains the private shell result");
    assert_eq!(stored_after_reopen, stored);
    reopened_lease
        .release()
        .await
        .expect("release reopened artifact session lease");

    let mut reopened_completed = reopened_root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to reopened artifact turn completions");
    let read_turn = submit_turn(
        &reopened_root,
        &mut reopened_completed,
        &session_id,
        "context-wire-artifact-read-turn",
        ARTIFACT_READ_INPUT,
        Vec::new(),
    )
    .await;
    assert_eq!(read_turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        read_turn.final_content.as_deref(),
        Some(context_wire::ARTIFACT_FINAL_RESPONSE)
    );

    let requests = wire.requests();
    assert_eq!(
        requests.len(),
        4,
        "shell and reopened artifact read turns issue exactly four root calls"
    );
    let artifact_path = format!("artifact://{artifact_id}");
    let recall_messages = wire_messages(&requests[2]);
    assert_eq!(
        recall_messages
            .iter()
            .filter_map(|message| message["tool_calls"].as_array())
            .flatten()
            .filter(|call| call["function"]["name"] == "read")
            .count(),
        0,
        "the reopened request carries the remembered shell history before the model selects a read"
    );
    assert!(recall_messages.iter().any(|message| {
        message["role"].as_str() == Some("user") && wire_text(message) == ARTIFACT_READ_INPUT
    }));

    let final_messages = wire_messages(&requests[3]);
    let read_call = final_messages
        .iter()
        .filter(|message| message["role"] == "assistant")
        .flat_map(|message| {
            message["tool_calls"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .find(|call| call["id"].as_str() == Some(context_wire::ARTIFACT_READ_CALL_ID))
        .expect("post-read request carries the model-generated artifact read call");
    assert_eq!(read_call["function"]["name"].as_str(), Some("read"));
    let read_arguments: serde_json::Value = serde_json::from_str(
        read_call["function"]["arguments"]
            .as_str()
            .expect("artifact read tool arguments JSON text"),
    )
    .expect("parse artifact read tool arguments");
    let read_arguments_object = read_arguments
        .as_object()
        .expect("artifact read arguments object");
    assert_eq!(
        read_arguments_object.len(),
        3,
        "artifact read uses only path plus existing line selectors, with no byte syntax"
    );
    assert_eq!(
        read_arguments_object
            .get("path")
            .and_then(serde_json::Value::as_str),
        Some(artifact_path.as_str())
    );
    assert_eq!(
        read_arguments_object
            .get("start_line")
            .and_then(serde_json::Value::as_u64),
        Some(context_wire::ARTIFACT_READ_START_LINE)
    );
    assert_eq!(
        read_arguments_object
            .get("end_line")
            .and_then(serde_json::Value::as_u64),
        Some(context_wire::ARTIFACT_READ_END_LINE)
    );
    assert_eq!(
        final_messages
            .iter()
            .filter_map(|message| message["tool_calls"].as_array())
            .flatten()
            .filter(|call| call["function"]["name"] == "read")
            .count(),
        1,
        "the reopened turn issues one artifact read call and the read result never recurses"
    );
    let read_result_message = final_messages
        .iter()
        .find(|message| {
            message["role"].as_str() == Some("tool")
                && message["tool_call_id"].as_str() == Some(context_wire::ARTIFACT_READ_CALL_ID)
        })
        .expect("final root request carries the artifact read tool result");
    let read_output = wire_text(read_result_message);
    assert!(
        read_output.starts_with('{'),
        "artifact recall returns the normal virtual JSON envelope without a recursive capture prefix"
    );
    let read_envelope: serde_json::Value =
        serde_json::from_str(&read_output).expect("parse artifact read virtual envelope");
    assert_eq!(read_envelope["status"].as_str(), Some("success"));
    let read_results = read_envelope["results"]
        .as_array()
        .expect("artifact read virtual results array");
    assert_eq!(read_results.len(), 1);
    assert_eq!(read_results[0]["path"].as_str(), Some(artifact_path.as_str()));
    assert_eq!(read_results[0]["status"].as_str(), Some("success"));
    assert_eq!(read_results[0]["truncated"].as_bool(), Some(false));
    assert!(read_results[0]["error"].is_null());
    let recalled_output = read_results[0]["output"]
        .as_str()
        .expect("artifact read selected tail text");
    let expected_tail = context_wire::artifact_selected_tail();
    let provenance_line = recalled_output
        .strip_suffix(expected_tail.as_str())
        .expect("artifact recall preserves the exact selected tail after its provenance line");
    let provenance_prefix = format!("artifact://{artifact_id} ");
    assert!(
        provenance_line.starts_with(provenance_prefix.as_str()),
        "artifact recall provenance line carries the leading locator token: {provenance_line}"
    );
    assert!(
        provenance_line.contains("tool: shell"),
        "artifact recall provenance names the source tool: {provenance_line}"
    );
    assert!(
        provenance_line.contains("completeness: complete"),
        "artifact recall provenance reports complete capture: {provenance_line}"
    );
    let expected_tail_ending = format!("{}\n", context_wire::ARTIFACT_TAIL_LINE);
    assert!(recalled_output.ends_with(expected_tail_ending.as_str()));
    assert!(!recalled_output.contains("context-wire-artifact-line-01"));
    assert_eq!(
        read_results[0]["feedback"]["data"]["id"].as_str(),
        Some(artifact_id.as_str())
    );
    assert_eq!(
        read_results[0]["feedback"]["data"]["tool"].as_str(),
        Some("shell")
    );
    assert_eq!(
        read_results[0]["feedback"]["data"]["complete"].as_bool(),
        Some(true)
    );

    let final_lease = bounded(
        "acquire final artifact JSONL session lease",
        reopened_store.lease_session(&session_id),
    )
    .await
    .expect("acquire final artifact JSONL session lease");
    let canonical_after_read = final_lease
        .load_messages(&root_agent)
        .await
        .expect("load canonical artifact read history");
    assert_eq!(canonical_after_read.len(), 8);
    assert_eq!(canonical_after_read[0].content, ARTIFACT_SHELL_INPUT);
    assert_eq!(canonical_after_read[2].content, bounded_output);
    assert_eq!(
        canonical_after_read[3].content,
        context_wire::ARTIFACT_FIRST_FINAL_RESPONSE
    );
    assert_eq!(canonical_after_read[4].role, Role::User);
    assert_eq!(canonical_after_read[4].content, ARTIFACT_READ_INPUT);
    assert_eq!(canonical_after_read[5].role, Role::Assistant);
    assert_eq!(canonical_after_read[5].tool_calls.len(), 1);
    assert_eq!(canonical_after_read[5].tool_calls[0].name, "read");
    assert_eq!(
        canonical_after_read[5].tool_calls[0]
            .arguments
            .get("path")
            .and_then(serde_json::Value::as_str),
        Some(artifact_path.as_str())
    );
    assert_eq!(canonical_after_read[6].role, Role::Tool);
    assert_eq!(
        canonical_after_read[6].tool_call_id.as_deref(),
        Some(context_wire::ARTIFACT_READ_CALL_ID)
    );
    assert_eq!(canonical_after_read[6].content, read_output);
    assert_eq!(canonical_after_read[7].role, Role::Assistant);
    assert_eq!(
        canonical_after_read[7].content,
        context_wire::ARTIFACT_FINAL_RESPONSE
    );
    assert_eq!(
        canonical_after_read
            .iter()
            .map(|message| message.tool_calls.len())
            .sum::<usize>(),
        2,
        "canonical history contains only the shell and artifact read tool calls"
    );
    assert_eq!(
        final_lease
            .get_private_result(&artifact_id)
            .await
            .expect("reload private shell result after artifact read")
            .as_ref(),
        Some(&stored)
    );
    final_lease
        .release()
        .await
        .expect("release final artifact JSONL session lease");
    stop_engine(&reopened_root, reopened_task).await;

    assert_eq!(
        wire.requests().len(),
        4,
        "artifact recall and history verification issue no provider calls"
    );
    drop(wire);
}
