#[cfg(unix)]
#[path = "../../../extensions/llm_providers/tests/common/mod.rs"]
mod provider_test_support;

#[cfg(unix)]
mod unix {
    use super::provider_test_support::{MockServer, Reply};
    use rcode_protocol::IMAGE_ATTACHMENTS_KEY;
    use serde_json::{json, Value};
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
    use tokio::net::TcpStream;
    use tokio::process::{Child, ChildStdin, ChildStdout, Command};

    const RESPONSE_TIMEOUT: Duration = Duration::from_secs(20);
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
    const TINY_PNG_BASE64: &str =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    const PNG_SESSION_ID: &str = "daemon-real-png-session";

    fn ws02_session_paths(home: &Path) -> Vec<PathBuf> {
        let workspaces = home.join(".rcode").join("workspaces");
        let entries = match std::fs::read_dir(workspaces) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(error) => panic!("read workspaces: {error}"),
        };
        entries
            .map(|entry| entry.expect("read workspace entry"))
            .flat_map(|entry| {
                let name = entry.file_name().into_string().expect("workspace UUID is UTF-8");
                let bytes = name.as_bytes();
                assert!(
                    bytes.len() == 36
                        && [8, 13, 18, 23].iter().all(|&i| bytes[i] == b'-')
                        && bytes[14] == b'4'
                        && matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
                        && bytes.iter().enumerate().all(|(i, byte)| {
                            [8, 13, 18, 23].contains(&i) || byte.is_ascii_hexdigit()
                        }),
                    "workspace directory must be a UUID v4: {name}"
                );
                match std::fs::read_dir(entry.path().join("sessions")) {
                    Ok(sessions) => sessions
                        .map(|session| session.expect("read session entry").path())
                        .collect::<Vec<_>>(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                    Err(error) => panic!("read workspace sessions: {error}"),
                }
            })
            .collect()
    }

    fn ws02_session_path(home: &Path, session_id: &str) -> Option<PathBuf> {
        ws02_session_paths(home)
            .into_iter()
            .find(|path| path.file_name().is_some_and(|name| name == session_id))
    }

    fn daemon_command(
        home: &Path,
        tmpdir: &Path,
        config: Option<&Path>,
        overrides: &[(&str, &str)],
    ) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rcode-daemon"));
        command
            .env_clear()
            .env("HOME", home)
            .env("TMPDIR", tmpdir)
            .current_dir(tmpdir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(config) = config {
            command.env("RCODE_CONFIG", config);
        } else {
            // Avoid the fixed default TCP port without overriding any session-store default.
            command
                .env("RCODE__FRONTEND__DAEMON__TRANSPORT__TYPE", "stdio_ndjson")
                .env("RCODE__FRONTEND__DAEMON__MAX_CONNECTIONS", "64")
                .env("RCODE__FRONTEND__DAEMON__MAX_FRAME_BYTES", "1048576")
                .env("RCODE__FRONTEND__DAEMON__MAX_REQUESTS_PER_SECOND", "20")
                .env("RCODE__FRONTEND__DAEMON__MAX_REQUEST_BURST", "40");
        }
        for &(name, value) in overrides {
            command.env(name, value);
        }
        command
    }

    struct StdioDaemon {
        child: Child,
        stdin: ChildStdin,
        stdout: Lines<BufReader<ChildStdout>>,
        stdout_lines: Vec<String>,
    }

    impl StdioDaemon {
        async fn spawn(
            home: &Path,
            tmpdir: &Path,
            config: Option<&Path>,
            overrides: &[(&str, &str)],
        ) -> Self {
            let mut child = daemon_command(home, tmpdir, config, overrides)
                .spawn()
                .expect("spawn rcode-daemon");
            let stdin = child.stdin.take().expect("piped daemon stdin");
            let stdout = child.stdout.take().expect("piped daemon stdout");

            Self {
                child,
                stdin,
                stdout: BufReader::new(stdout).lines(),
                stdout_lines: Vec::new(),
            }
        }

        async fn read_frame(&mut self) -> Value {
            let line = tokio::time::timeout(RESPONSE_TIMEOUT, self.stdout.next_line())
                .await
                .expect("timed out waiting for JSON-RPC frame")
                .expect("read daemon stdout")
                .expect("daemon closed stdout before responding");
            let frame = parse_jsonrpc_line(&line);
            self.stdout_lines.push(line);
            frame
        }

        async fn send_frame(&mut self, frame: &[u8]) {
            self.stdin.write_all(frame).await.expect("write JSON-RPC frame");
            self.stdin.write_all(b"\n").await.expect("terminate JSON-RPC frame");
            self.stdin.flush().await.expect("flush JSON-RPC frame");
        }

        async fn request_any(&mut self, request: &[u8], expected_id: u64) -> Value {
            self.send_frame(request).await;

            loop {
                let frame = self.read_frame().await;
                if frame.get("id").and_then(Value::as_u64) == Some(expected_id) {
                    return frame;
                }
                assert!(
                    frame.get("id").is_none(),
                    "unexpected JSON-RPC response before id {expected_id}: {frame}"
                );
                assert!(
                    frame.get("method").and_then(Value::as_str).is_some(),
                    "unexpected JSON-RPC notification: {frame}"
                );
            }
        }

        async fn request(&mut self, request: &[u8], expected_id: u64) -> Value {
            let frame = self.request_any(request, expected_id).await;
            assert!(frame.get("error").is_none(), "JSON-RPC error response: {frame}");
            assert!(frame.get("result").is_some(), "missing JSON-RPC result: {frame}");
            frame
        }

        async fn notifications_since(
            &mut self,
            start: usize,
            expected_methods: &[&str],
            count: usize,
        ) -> Vec<Value> {
            let mut next = start;
            let mut notifications = Vec::with_capacity(count);
            while notifications.len() < count {
                if next == self.stdout_lines.len() {
                    self.read_frame().await;
                }
                let frame = parse_jsonrpc_line(&self.stdout_lines[next]);
                next += 1;
                if frame.get("id").is_some() {
                    continue;
                }
                let method = frame["method"].as_str().expect("notification method");
                assert!(
                    expected_methods.contains(&method),
                    "unexpected notification: {frame}"
                );
                notifications.push(frame);
            }
            notifications
        }

        async fn activity_notifications_through(
            &mut self,
            start: usize,
            operation_id: &str,
        ) -> Vec<Value> {
            let mut next = start;
            let mut notifications = Vec::new();
            loop {
                if next == self.stdout_lines.len() {
                    self.read_frame().await;
                }
                let frame = parse_jsonrpc_line(&self.stdout_lines[next]);
                next += 1;
                if frame.get("id").is_some() {
                    continue;
                }
                let method = frame["method"].as_str().expect("notification method");
                if method == "command.confirmation_ready" {
                    continue;
                }
                assert_eq!(
                    method,
                    "activity.completed",
                    "only activity.completed is selected: {frame}"
                );
                let received_operation_id = frame["params"]["operation_id"]
                    .as_str()
                    .expect("activity notification includes operation_id");
                let is_barrier = received_operation_id == operation_id;
                notifications.push(frame);
                if is_barrier {
                    return notifications;
                }
            }
        }

        async fn read_confirmation_ready(&mut self, request_id: u64) {
            let mut next = self.stdout_lines.len();
            loop {
                if next == self.stdout_lines.len() {
                    self.read_frame().await;
                }
                let notification = parse_jsonrpc_line(&self.stdout_lines[next]);
                next += 1;
                if notification.get("id").is_some() {
                    continue;
                }
                if notification["method"] == json!("command.confirmation_ready") {
                    assert_eq!(notification["jsonrpc"], json!("2.0"));
                    assert_eq!(notification["params"], json!({ "request_id": request_id }));
                    return;
                }
                assert_eq!(
                    notification["method"],
                    json!("activity.completed"),
                    "only activity.completed may precede confirmation readiness: {notification}"
                );
            }
        }

        async fn terminate(self, signal: &str) -> Vec<String> {
            let Self { child, stdin, mut stdout, mut stdout_lines } = self;
            let pid = child.id().expect("daemon process is still running").to_string();
            let shutdown_deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
            let signal_process = Command::new("/bin/kill")
                .env_clear()
                .args([signal, pid.as_str()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .expect("signal daemon");
            let signal_output = tokio::time::timeout(RESPONSE_TIMEOUT, signal_process.wait_with_output())
                .await
                .expect("signal command did not exit within the timeout")
                .expect("wait for signal command");
            assert!(
                signal_output.status.success(),
                "kill {signal} failed for daemon pid {pid}: {}",
                String::from_utf8_lossy(&signal_output.stderr)
            );

            let output = tokio::time::timeout_at(shutdown_deadline, child.wait_with_output())
                .await
                .expect("daemon did not shut down with stdin still open")
                .expect("wait for daemon");
            drop(stdin);
            assert_eq!(
                output.status.code(),
                Some(0),
                "daemon exited with {}; stderr: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );

            while let Some(line) = tokio::time::timeout(SHUTDOWN_TIMEOUT, stdout.next_line())
                .await
                .expect("timed out draining daemon stdout")
                .expect("read daemon stdout")
            {
                parse_jsonrpc_line(&line);
                stdout_lines.push(line);
            }
            stdout_lines
        }
    }

    struct TcpDaemon {
        child: Child,
    }

    impl TcpDaemon {
        async fn spawn(home: &Path, tmpdir: &Path, config: &Path) -> Self {
            let mut command = daemon_command(home, tmpdir, Some(config), &[]);
            command
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            let child = command.spawn().expect("spawn TCP daemon");
            Self { child }
        }

        async fn terminate(mut self) {
            let pid = self.child.id().expect("daemon process is still running").to_string();
            let shutdown_deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
            let mut signal_command = Command::new("/bin/kill");
            signal_command
                .env_clear()
                .args(["-TERM", pid.as_str()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let signal_output = tokio::time::timeout(RESPONSE_TIMEOUT, signal_command.output())
                .await
                .expect("signal command did not exit within the timeout")
                .expect("wait for signal command");
            assert!(
                signal_output.status.success(),
                "kill -TERM failed for daemon pid {pid}: {}",
                String::from_utf8_lossy(&signal_output.stderr)
            );

            let status = tokio::time::timeout_at(shutdown_deadline, self.child.wait())
                .await
                .expect("daemon did not shut down")
                .expect("wait for daemon");
            assert_eq!(status.code(), Some(0), "daemon exited with {status}");
        }
    }

    struct TcpJsonRpcClient {
        reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
        writer: tokio::net::tcp::OwnedWriteHalf,
    }

    impl TcpJsonRpcClient {
        async fn connect(addr: SocketAddr) -> Self {
            let stream = tokio::time::timeout(RESPONSE_TIMEOUT, async {
                loop {
                    if let Ok(stream) = TcpStream::connect(addr).await {
                        return stream;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("timed out waiting for the TCP daemon listener");
            let (reader, writer) = stream.into_split();
            Self {
                reader: BufReader::new(reader),
                writer,
            }
        }

        async fn request(
            &mut self,
            id: u64,
            method: &str,
            params: Value,
        ) -> (Value, Vec<Value>) {
            let request = serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }))
            .expect("encode JSON-RPC request");
            self.writer.write_all(&request).await.expect("write JSON-RPC request");
            self.writer.write_all(b"\n").await.expect("terminate JSON-RPC request");
            self.writer.flush().await.expect("flush JSON-RPC request");

            let mut notifications = Vec::new();
            loop {
                let frame = self.read_frame().await;
                if frame.get("id").and_then(Value::as_u64) == Some(id) {
                    assert!(frame.get("error").is_none(), "JSON-RPC error response: {frame}");
                    assert!(frame.get("result").is_some(), "missing JSON-RPC result: {frame}");
                    return (frame, notifications);
                }
                assert!(
                    frame.get("id").is_none(),
                    "unexpected JSON-RPC response before id {id}: {frame}"
                );
                notifications.push(frame);
            }
        }

        async fn read_frame(&mut self) -> Value {
            let mut line = String::new();
            let bytes = tokio::time::timeout(RESPONSE_TIMEOUT, self.reader.read_line(&mut line))
                .await
                .expect("timed out waiting for JSON-RPC frame")
                .expect("read daemon TCP stream");
            assert_ne!(bytes, 0, "daemon closed the TCP connection");
            parse_jsonrpc_line(&line)
        }

        async fn next_notification(&mut self) -> Value {
            let frame = self.read_frame().await;
            assert!(frame.get("id").is_none(), "unexpected JSON-RPC response: {frame}");
            assert!(
                frame.get("method").and_then(Value::as_str).is_some(),
                "invalid JSON-RPC notification: {frame}"
            );
            frame
        }

        async fn operation_message(
            &mut self,
            mut notifications: Vec<Value>,
            operation_id: &str,
        ) -> Value {
            while notifications.is_empty() {
                notifications.push(self.next_notification().await);
            }
            assert_eq!(notifications.len(), 1, "{notifications:?}");
            let notification = notifications.pop().expect("one operation.message notification");
            assert_eq!(notification["method"].as_str(), Some("operation.message"));
            assert_eq!(
                notification["params"]["operation_id"].as_str(),
                Some(operation_id)
            );
            notification
        }
    }

    fn write_tcp_config(path: &Path, log_file: &Path, port: u16) {
        write_config_with_transport(
            path,
            log_file,
            &format!("type = \"tcp_loopback\", port = {port}"),
        );
    }

    fn assert_operation_message(
        notification: &Value,
        operation_id: &str,
        source_id: &str,
        expected_kind: &str,
        expected_status: &str,
        private_title: &str,
    ) {
        assert_eq!(notification["method"].as_str(), Some("operation.message"));
        let params = notification["params"]
            .as_object()
            .expect("operation.message params object");
        let mut keys = params.keys().map(String::as_str).collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(keys, ["content", "kind", "operation_id", "source_id", "status"]);
        assert_eq!(params["operation_id"].as_str(), Some(operation_id));
        assert_eq!(params["source_id"].as_str(), Some(source_id));
        assert_eq!(params["kind"].as_str(), Some(expected_kind));
        assert_eq!(params["status"].as_str(), Some(expected_status));

        let content = params["content"]
            .as_str()
            .expect("operation.message safe content");
        assert!(!content.contains(private_title));
        let lower = content.to_ascii_lowercase();
        for pronoun in [
            "i", "me", "my", "mine", "we", "us", "our", "you", "your", "yours",
            "yourself", "self", "viewer", "is_self",
        ] {
            assert!(
                !lower
                    .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                    .any(|word| word == pronoun),
                "server message contains viewer-relative wording: {content}"
            );
        }
    }


    // DMN-API-03 / PROTO-API-03 / PROTO-API-12: global operation messages preserve owner source.
    #[tokio::test]
    async fn global_operation_messages_keep_rpc_source_and_typed_results_explicit() {
        let temp = tempfile::tempdir().expect("create isolated operation-message directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
            .expect("reserve ephemeral loopback port");
        let port = listener.local_addr().expect("read ephemeral TCP port").port();
        drop(listener);
        write_tcp_config(&config, &log_file, port);

        let provider = MockServer::start(vec![provider_reply("auto-created turn reply")]).await;
        let base_url = serde_json::to_string(&format!("{}/v1", provider.base_url()))
            .expect("serialize loopback provider URL for TOML");
        append_config(
            &config,
            &format!(
                "\n[agent_runtime]\nauto_create_session = true\n\
                 [llm_providers.providers.openai]\nkind = \"openai_compat\"\nbase_url = {base_url}\n"
            ),
        );


        let daemon = TcpDaemon::spawn(&home, &tmpdir, &config).await;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let mut first = TcpJsonRpcClient::connect(addr).await;
        let mut second = TcpJsonRpcClient::connect(addr).await;

        let (unsubscribed_create, create_notifications) = first
            .request(
                1,
                "session.create",
                json!({"title": "before explicit subscription", "metadata": {}}),
            )
            .await;
        assert_eq!(unsubscribed_create["id"], json!(1));
        assert!(create_notifications.is_empty(), "actions do not enroll connections");
        let (unsubscribed_health, health_notifications) =
            second.request(1, "health", json!({})).await;
        assert_eq!(unsubscribed_health["id"], json!(1));
        assert!(health_notifications.is_empty(), "unsubscribed connections receive no events");

        let subscribe_params = json!({"global": true, "events": ["operation.message"]});
        let (first_subscription, first_notifications) = first
            .request(2, "events.subscribe", subscribe_params.clone())
            .await;
        assert!(first_notifications.is_empty(), "subscriptions do not replay earlier events");
        let first_source_id = first_subscription["result"]["source_id"]
            .as_str()
            .expect("operation.message subscription returns its connection source_id")
            .to_owned();
        assert!(first_source_id.starts_with("rpc:"));

        let (repeated_subscription, repeated_notifications) = first
            .request(3, "events.subscribe", subscribe_params.clone())
            .await;
        assert!(repeated_notifications.is_empty());
        assert_eq!(
            repeated_subscription["result"]["source_id"].as_str(),
            Some(first_source_id.as_str()),
            "a connection keeps the same source_id across subscriptions"
        );

        let (second_subscription, second_notifications) =
            second.request(2, "events.subscribe", subscribe_params).await;
        assert!(second_notifications.is_empty(), "subscriptions do not replay earlier events");
        let second_source_id = second_subscription["result"]["source_id"]
            .as_str()
            .expect("operation.message subscription returns its connection source_id")
            .to_owned();
        assert!(second_source_id.starts_with("rpc:"));
        assert_ne!(first_source_id, second_source_id);

        let private_title = "private operation result title";
        let (created, first_notifications) = first
            .request(
                4,
                "session.create",
                json!({"title": private_title, "metadata": {"custom": "preserved"}}),
            )
            .await;
        assert_eq!(created["id"], json!(4), "the initiating JSON-RPC ID is preserved");
        let result = &created["result"];
        let operation_id = result["operation_id"]
            .as_str()
            .expect("session.create retains its typed operation envelope");
        assert!(!operation_id.is_empty());
        let outcome = &result["outcome"];
        let meta = &outcome["meta"];
        let session_id = meta["session_id"]
            .as_str()
            .expect("typed SessionCreateResult meta retains session_id");
        assert!(!session_id.is_empty());
        assert_eq!(meta["title"].as_str(), Some(private_title));
        assert_eq!(meta["metadata"]["custom"].as_str(), Some("preserved"));
        assert!(meta.get("workspace_trust_summary").is_none());

        let first_message = first
            .operation_message(first_notifications, operation_id)
            .await;
        let second_message = second.operation_message(Vec::new(), operation_id).await;
        assert_eq!(
            first_message, second_message,
            "all subscribers receive the same neutral operation source"
        );
        assert_operation_message(
            &first_message,
            operation_id,
            &first_source_id,
            "session.create",
            "succeeded",
            private_title,
        );

        let new_title = "command private title marker";
        let new_input = format!("/new \"{new_title}\"");
        let (new_action, new_notifications) = first
            .request(5, "command.execute", json!({"input": new_input}))
            .await;
        assert_eq!(new_action["id"], json!(5));
        let new_result = &new_action["result"];
        let new_operation_id = new_result["operation_id"]
            .as_str()
            .expect("/new action retains its operation envelope");
        assert_ne!(new_operation_id, operation_id);
        assert_eq!(new_result["outcome"]["is_error"], json!(false));
        assert!(
            new_result["outcome"]["content"].as_str().is_some(),
            "/new keeps its typed CommandOutput result"
        );
        let first_new_message = first
            .operation_message(new_notifications, new_operation_id)
            .await;
        let second_new_message = second
            .operation_message(Vec::new(), new_operation_id)
            .await;
        assert_eq!(first_new_message, second_new_message);
        assert_operation_message(
            &first_new_message,
            new_operation_id,
            &first_source_id,
            "session.create",
            "succeeded",
            new_title,
        );

        let (listed, list_notifications) = first.request(6, "session.list", json!({})).await;
        assert!(list_notifications.is_empty());
        let command_session_id = listed["result"]
            .as_array()
            .expect("session.list returns typed session metadata")
            .iter()
            .find(|session| session["title"].as_str() == Some(new_title))
            .and_then(|session| session["session_id"].as_str())
            .expect("/new creates a session with its requested title")
            .to_owned();

        let model_input = "/model \"openai/gpt-4.1:high\" \"anthropic/claude-sonnet-4:default\" \"openai/o3:default\"";
        let (model_action, model_notifications) = first
            .request(
                7,
                "command.execute",
                json!({"input": model_input, "session_id": command_session_id}),
            )
            .await;
        assert_eq!(model_action["id"], json!(7));
        let model_result = &model_action["result"];
        let model_operation_id = model_result["operation_id"]
            .as_str()
            .expect("/model action retains its operation envelope");
        assert_ne!(model_operation_id, new_operation_id);
        assert_eq!(model_result["outcome"]["is_error"], json!(false));
        assert!(
            model_result["outcome"]["content"].as_str().is_some(),
            "/model keeps its typed CommandOutput result"
        );
        let first_model_message = first
            .operation_message(model_notifications, model_operation_id)
            .await;
        let second_model_message = second
            .operation_message(Vec::new(), model_operation_id)
            .await;
        assert_eq!(first_model_message, second_model_message);
        assert_operation_message(
            &first_model_message,
            model_operation_id,
            &first_source_id,
            "session.model.update",
            "succeeded",
            model_input,
        );

        let (modeled_sessions, modeled_notifications) =
            first.request(8, "session.list", json!({})).await;
        assert!(modeled_notifications.is_empty());
        let modeled_session = modeled_sessions["result"]
            .as_array()
            .expect("session.list returns typed session metadata")
            .iter()
            .find(|session| session["session_id"].as_str() == Some(command_session_id.as_str()))
            .expect("model action leaves its session live");
        assert_eq!(
            modeled_session["metadata"]["model"].as_str(),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            modeled_session["metadata"]["model_fallbacks"].as_str(),
            Some("anthropic/claude-sonnet-4:default,openai/o3:default")
        );

        let unknown_session_id = "unknown-session-private-target";
        let private_reason = "private-close-reason-marker";
        let (unknown_close, close_notifications) = first
            .request(
                9,
                "session.close",
                json!({"session_id": unknown_session_id, "reason": private_reason}),
            )
            .await;
        assert_eq!(unknown_close["id"], json!(9));
        let close_result = &unknown_close["result"];
        let close_operation_id = close_result["operation_id"]
            .as_str()
            .expect("unknown session.close retains its operation envelope");
        assert_eq!(close_result["outcome"]["closed"], json!(false));
        let first_close_message = first
            .operation_message(close_notifications, close_operation_id)
            .await;
        let second_close_message = second
            .operation_message(Vec::new(), close_operation_id)
            .await;
        assert_eq!(first_close_message, second_close_message);
        let close_params = first_close_message["params"]
            .as_object()
            .expect("unknown close operation.message params");
        let mut close_keys = close_params.keys().map(String::as_str).collect::<Vec<_>>();
        close_keys.sort_unstable();
        assert_eq!(close_keys, ["content", "kind", "operation_id", "source_id", "status"]);
        assert_eq!(
            close_params["operation_id"].as_str(),
            Some(close_operation_id)
        );
        assert_eq!(close_params["source_id"].as_str(), Some(first_source_id.as_str()));
        assert_eq!(close_params["kind"].as_str(), Some("session.close"));
        assert_eq!(close_params["status"].as_str(), Some("no_op"));
        let close_content = close_params["content"]
            .as_str()
            .expect("safe target-free unknown-close summary");
        for private_value in [
            unknown_session_id,
            private_reason,
            private_title,
            new_title,
        ] {
            assert!(
                !close_content.contains(private_value),
                "unknown-close summary leaked private value {private_value:?}: {close_content}"
            );
        }

        let auto_created_marker = "private7";
        let (turn, turn_notifications) = first
            .request(
                10,
                "turn.submit",
                json!({
                    "session_id": auto_created_marker,
                    "input": "Answer briefly."
                }),
            )
            .await;
        assert_eq!(turn["id"], json!(10));
        assert!(turn_notifications.is_empty(), "turn.submit does not publish operation.message");
        let turn_result = &turn["result"];
        let turn_operation_id = turn_result["operation_id"]
            .as_str()
            .expect("turn.submit retains its typed operation envelope");
        let turn_outcome = &turn_result["outcome"];
        let turn_event = &turn_outcome["turn"];
        assert_eq!(turn_event["operation_id"].as_str(), Some(turn_operation_id));
        assert_eq!(turn_event["session_id"].as_str(), Some(auto_created_marker));
        assert_eq!(turn_event["status"].as_str(), Some("completed"));
        assert_eq!(
            turn_event["final_content"].as_str(),
            Some("auto-created turn reply")
        );
        assert!(
            turn_outcome["workspace_trust_summary"]
                .as_str()
                .is_some_and(|summary| !summary.is_empty()),
            "implicit session creation returns its trust summary inline: {turn}"
        );
        assert!(turn_event.get("workspace_trust_summary").is_none());

        let (successful_close, close_notifications) = first
            .request(
                11,
                "session.close",
                json!({"session_id": auto_created_marker}),
            )
            .await;
        assert_eq!(successful_close["id"], json!(11));
        let close_result = &successful_close["result"];
        let close_operation_id = close_result["operation_id"]
            .as_str()
            .expect("successful session.close retains its operation envelope");
        assert_eq!(close_result["outcome"]["closed"], json!(true));
        let first_successful_close_message = first
            .operation_message(close_notifications, close_operation_id)
            .await;
        let second_successful_close_message = second
            .operation_message(Vec::new(), close_operation_id)
            .await;
        assert_eq!(
            first_successful_close_message,
            second_successful_close_message
        );
        let successful_close_params = first_successful_close_message["params"]
            .as_object()
            .expect("successful close operation.message params");
        assert_eq!(
            successful_close_params["operation_id"].as_str(),
            Some(close_operation_id)
        );
        assert_eq!(
            successful_close_params["kind"].as_str(),
            Some("session.close")
        );
        assert_eq!(
            successful_close_params["source_id"].as_str(),
            Some(first_source_id.as_str())
        );
        assert_eq!(
            successful_close_params["status"].as_str(),
            Some("succeeded")
        );
        let successful_close_content = successful_close_params["content"]
            .as_str()
            .expect("successful close summary");
        assert!(!successful_close_content.is_empty());
        let second_successful_close_content = second_successful_close_message["params"]["content"]
            .as_str()
            .expect("second subscriber receives the successful close summary");
        for (recipient, content) in [
            ("first", successful_close_content),
            ("second", second_successful_close_content),
        ] {
            assert!(
                !content.contains(auto_created_marker),
                "successful close summary leaked the caller-supplied session ID to {recipient}: {content}"
            );
        }



        let (_, first_late_notifications) = first.request(12, "health", json!({})).await;
        let (_, second_late_notifications) = second.request(3, "health", json!({})).await;
        assert!(first_late_notifications.is_empty());
        assert!(second_late_notifications.is_empty());
        drop(first);
        drop(second);
        daemon.terminate().await;
    }


    fn parse_jsonrpc_line(line: &str) -> Value {
        let frame: Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("non-JSON line on daemon stdout ({error}): {line}"));
        assert_eq!(frame.get("jsonrpc").and_then(Value::as_str), Some("2.0"), "{line}");
        frame
    }

    fn assert_response_ids(lines: &[String], expected_ids: &[u64]) {
        let mut ids = Vec::new();
        for line in lines {
            let frame = parse_jsonrpc_line(line);
            if let Some(id) = frame.get("id") {
                assert!(frame.get("error").is_none(), "JSON-RPC error response: {frame}");
                assert!(frame.get("result").is_some(), "missing JSON-RPC result: {frame}");
                ids.push(id.as_u64().expect("numeric JSON-RPC response id"));
            } else {
                assert!(
                    frame.get("method").and_then(Value::as_str).is_some(),
                    "invalid JSON-RPC notification: {frame}"
                );
            }
        }
        assert_eq!(ids, expected_ids, "unexpected stdout response sequence");
    }

    fn assert_operation_envelope(response: &Value) -> &str {
        response["result"]["operation_id"]
            .as_str()
            .expect("admitted command result includes its operation_id")
    }

    fn assert_has_line(content: &str, expected: &str) {
        assert!(
            content.lines().any(|line| line == expected),
            "missing expected line `{expected}` in:\n{content}"
        );
    }

    fn protected_section<'a>(content: &'a str, header: &str) -> &'a str {
        let start = content
            .find(&format!("{header}\n"))
            .unwrap_or_else(|| panic!("missing protected section {header} in:\n{content}"));
        let rest = &content[start + header.len() + 1..];
        let end = rest.find("\n\n").unwrap_or(rest.len());
        &rest[..end]
    }

    fn write_config(path: &Path, log_file: &Path) {
        write_config_with_transport(path, log_file, "type = \"stdio_ndjson\"");
    }

    fn write_config_with_transport(path: &Path, log_file: &Path, transport: &str) {
        write_config_with_schedules(path, log_file, transport, "schedules = []\n");
    }

    fn write_config_with_schedules(
        path: &Path,
        log_file: &Path,
        transport: &str,
        schedules: &str,
    ) {
        let log_file = serde_json::to_string(&log_file.to_string_lossy())
            .expect("serialize log file path for TOML");
        std::fs::write(
            path,
            format!(
                concat!(
                    "[frontend.daemon]\n",
                    "transport = {{ {transport} }}\n",
                    "max_connections = 64\n",
                    "max_frame_bytes = 1048576\n",
                    "max_requests_per_second = 20\n",
                    "max_request_burst = 40\n",
                    "{schedules}",
                    "[config_loader]\n",
                    "watch_enabled = false\n",
                    "\n",
                    "\n",
                    "[observability]\n",
                    "log_file = {}\n"
                ),
                log_file,
                transport = transport,
                schedules = schedules
            ),
        )
        .expect("write temporary daemon config");
    }

    fn append_config(path: &Path, contents: &str) {
        let mut config = std::fs::read_to_string(path).expect("read temporary daemon config");
        config.push_str(contents);
        std::fs::write(path, config).expect("update temporary daemon config");
    }

    fn write_memory_store_config(path: &Path, log_file: &Path, data_dir: &Path, fsync: bool) {
        write_config(path, log_file);
        let data_dir = serde_json::to_string(&data_dir.to_string_lossy())
            .expect("serialize session data directory for TOML");
        append_config(
            path,
            &format!(
                "\n[session_store]\nbackend = \"memory\"\nfsync_on_append = {fsync}\ndata_dir = {data_dir}\n"
            ),
        );
    }

    fn provider_reply(content: &str) -> Reply {
        Reply::sse(vec![
            format!(
                "data: {}\n\n",
                json!({"choices": [{"index": 0, "delta": {"content": content}, "finish_reason": "stop"}]})
            ),
            "data: [DONE]\n\n".to_string(),
        ])
    }

    fn image_provider_reply(content: &str, prompt_tokens: u64, completion_tokens: u64) -> Reply {
        Reply::sse(vec![
            format!(
                "data: {}\n\n",
                json!({
                    "choices": [
                        {"index": 0, "delta": {"content": content}, "finish_reason": "stop"}
                    ],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens
                    }
                })
            ),
            "data: [DONE]\n\n".to_string(),
        ])
    }

    fn write_config_with_frame_limit(path: &Path, log_file: &Path, max_frame_bytes: usize) {
        write_config(path, log_file);
        let contents = std::fs::read_to_string(path).expect("read temporary daemon config");
        let updated = contents.replacen(
            "max_frame_bytes = 1048576",
            &format!("max_frame_bytes = {max_frame_bytes}"),
            1,
        );
        assert_ne!(contents, updated, "base config must contain the frame limit line");
        std::fs::write(path, updated).expect("write frame-limited daemon config");
    }

    fn append_real_png_provider_config(path: &Path, provider: &MockServer) {
        let base_url = serde_json::to_string(&format!("{}/v1", provider.base_url()))
            .expect("serialize loopback provider URL for TOML");
        append_config(
            path,
            &format!(
                "\n[agent_runtime]\nauto_create_session = true\n\
                 [llm_providers.providers.openai]\n\
                 kind = \"openai_compat\"\n\
                 base_url = {base_url}\n\
                 auto_discover = false\n\
                 models = [{{ id = \"gpt-4o-mini\", display_name = \"GPT-4o mini\", context_window = 8192 }}]\n"
            ),
        );
    }

    async fn create_session(daemon: &mut StdioDaemon, id: u64, title: &str) -> String {
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": id, "method": "session.create",
            "params": {"title": title, "metadata": {}}
        }))
        .expect("encode session.create request");
        let response = daemon.request(&request, id).await;
        assert!(
            response["result"]["operation_id"].as_str().is_some(),
            "session.create returns an operation envelope: {response}"
        );
        response["result"]["outcome"]["meta"]["session_id"]
            .as_str()
            .expect("session.create outcome meta includes session_id")
            .to_owned()
    }

    async fn subscribe_to_turn_events(
        daemon: &mut StdioDaemon,
        id: u64,
        session_id: &str,
    ) {
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "events.subscribe",
            "params": {
                "session_id": session_id,
                "events": ["session.turn.completed", "activity.completed"]
            }
        }))
        .expect("encode events.subscribe request");
        let response = daemon.request(&request, id).await;
        assert_eq!(
            response["result"]["scope"]["session_id"].as_str(),
            Some(session_id),
            "{response}"
        );
        let events = response["result"]["events"]
            .as_array()
            .expect("events.subscribe acknowledgement lists selected events");
        assert!(events.iter().any(|event| event.as_str() == Some("session.turn.completed")));
        assert!(events.iter().any(|event| event.as_str() == Some("activity.completed")));
    }

    async fn submit_turn(
        daemon: &mut StdioDaemon,
        id: u64,
        session_id: &str,
        input: &str,
        expected_reply: &str,
    ) -> (String, String) {
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": id, "method": "turn.submit",
            "params": {"session_id": session_id, "input": input}
        }))
        .expect("encode turn.submit request");
        let response = daemon.request(&request, id).await;
        let operation_id = response["result"]["operation_id"]
            .as_str()
            .expect("turn.submit response includes an operation ID")
            .to_owned();
        let outcome = &response["result"]["outcome"]["turn"];
        assert_eq!(outcome["operation_id"].as_str(), Some(operation_id.as_str()), "{response}");
        assert_eq!(outcome["session_id"].as_str(), Some(session_id), "{response}");
        assert_eq!(outcome["status"].as_str(), Some("completed"), "{response}");
        assert_eq!(outcome["final_content"].as_str(), Some(expected_reply), "{response}");
        let turn_id = outcome["turn_id"]
            .as_str()
            .expect("turn.submit outcome turn includes turn_id")
            .to_owned();
        (turn_id, operation_id)
    }

    fn assert_no_notifications(lines: &[String]) {
        for line in lines {
            let frame = parse_jsonrpc_line(line);
            assert!(
                frame.get("id").is_some(),
                "event delivery requires an explicit subscription: {frame}"
            );
        }
    }
    fn assert_sessions(frame: &Value, expected: &[&str]) {
        let sessions = frame["result"].as_array().expect("session.list result array");
        assert_eq!(sessions.len(), expected.len(), "{frame}");
        for id in expected {
            assert!(
                sessions.iter().any(|session| session["session_id"].as_str() == Some(*id)),
                "session {id} is missing: {frame}"
            );
        }
    }
    fn assert_turn_notifications(
        notifications: &[Value],
        session_id: &str,
        turn_id: &str,
        operation_id: &str,
    ) {
        assert_eq!(notifications.len(), 2, "{notifications:?}");
        let completed = notifications
            .iter()
            .find(|frame| frame["method"].as_str() == Some("session.turn.completed"))
            .expect("selected session.turn.completed notification");
        assert_eq!(completed["params"]["session_id"].as_str(), Some(session_id));
        assert_eq!(completed["params"]["turn_id"].as_str(), Some(turn_id));
        assert_eq!(completed["params"]["operation_id"].as_str(), Some(operation_id));

        let activity = notifications
            .iter()
            .find(|frame| frame["method"].as_str() == Some("activity.completed"))
            .expect("selected activity.completed notification");
        assert_eq!(activity["params"]["operation_id"].as_str(), Some(operation_id));
        assert_eq!(activity["params"]["kind"].as_str(), Some("turn.submit"));
        assert_eq!(activity["params"]["status"].as_str(), Some("succeeded"));
        assert!(activity["params"].get("session_id").is_none());
    }

    #[tokio::test]
    async fn stdio_daemon_serves_jsonrpc_and_persists_sessions_across_restart() {
        let temp = tempfile::tempdir().expect("create isolated temp directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let provider = MockServer::start(vec![
            provider_reply("first reply"),
            provider_reply("second reply"),
            provider_reply("first continuation reply"),
            provider_reply("second continuation reply"),
        ])
        .await;
        write_config(&config, &log_file);
        let base_url = serde_json::to_string(&format!("{}/v1", provider.base_url()))
            .expect("serialize loopback provider URL for TOML");
        append_config(
            &config,
            &format!(
                "\n[llm_providers.providers.openai]\nkind = \"openai_compat\"\nbase_url = {base_url}\n"
            ),
        );

        let mut first = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let health = first
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let first_id = create_session(&mut first, 2, "first session").await;
        let second_id = create_session(&mut first, 3, "second session").await;
        assert_ne!(first_id, second_id);
        assert_no_notifications(&first.stdout_lines);

        let listed = first
            .request(br#"{"jsonrpc":"2.0","id":4,"method":"session.list","params":{}}"#, 4)
            .await;
        assert_sessions(&listed, &[&first_id, &second_id]);
        subscribe_to_turn_events(&mut first, 5, &first_id).await;
        subscribe_to_turn_events(&mut first, 6, &second_id).await;

        let notification_start = first.stdout_lines.len();
        let (first_turn, first_operation) =
            submit_turn(&mut first, 7, &first_id, "first prompt", "first reply").await;
        let first_notifications = first
            .notifications_since(
                notification_start,
                &["session.turn.completed", "activity.completed"],
                2,
            )
            .await;
        assert_turn_notifications(
            &first_notifications,
            &first_id,
            &first_turn,
            &first_operation,
        );

        let notification_start = first.stdout_lines.len();
        let (second_turn, second_operation) =
            submit_turn(&mut first, 8, &second_id, "second prompt", "second reply").await;
        let second_notifications = first
            .notifications_since(
                notification_start,
                &["session.turn.completed", "activity.completed"],
                2,
            )
            .await;
        assert_turn_notifications(
            &second_notifications,
            &second_id,
            &second_turn,
            &second_operation,
        );
        assert_ne!(first_operation, second_operation);

        // Explicitly repeating the default must not change the effective configuration.
        append_config(&config, "\n[session_store]\nfsync_on_append = true\n");
        let reload = first
            .request(br#"{"jsonrpc":"2.0","id":9,"method":"config.reload","params":{}}"#, 9)
            .await;
        assert!(
            reload["result"]["operation_id"].as_str().is_some(),
            "config.reload returns an operation envelope: {reload}"
        );
        assert_eq!(reload["result"]["outcome"]["status"].as_str(), Some("Unchanged"), "{reload}");

        let first_stdout = first.terminate("-TERM").await;
        assert_response_ids(&first_stdout, &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let first_meta = ws02_session_path(&home, &first_id)
            .expect("first session workspace")
            .join("meta.json");
        assert!(
            first_meta.is_file(),
            "first clean shutdown leaves JSONL session metadata durable"
        );

        let mut second = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let health = second
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let attach_first_request = format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"session.attach","params":{{"session_id":"{first_id}"}}}}"#
        );
        let attached_first = second
            .request(attach_first_request.as_bytes(), 2)
            .await;
        assert_eq!(
            attached_first["result"]["outcome"]["session_id"].as_str(),
            Some(first_id.as_str())
        );
        let attach_second_request = format!(
            r#"{{"jsonrpc":"2.0","id":3,"method":"session.attach","params":{{"session_id":"{second_id}"}}}}"#
        );
        let attached_second = second
            .request(attach_second_request.as_bytes(), 3)
            .await;
        assert_eq!(
            attached_second["result"]["outcome"]["session_id"].as_str(),
            Some(second_id.as_str())
        );
        let listed = second
            .request(br#"{"jsonrpc":"2.0","id":4,"method":"session.list","params":{}}"#, 4)
            .await;
        assert_sessions(&listed, &[&first_id, &second_id]);
        submit_turn(
            &mut second,
            5,
            &first_id,
            "first continuation",
            "first continuation reply",
        )
        .await;
        submit_turn(
            &mut second,
            6,
            &second_id,
            "second continuation",
            "second continuation reply",
        )
        .await;
        assert_no_notifications(&second.stdout_lines);

        let second_stdout = second.terminate("-INT").await;
        assert_response_ids(&second_stdout, &[1, 2, 3, 4, 5, 6]);
        let second_meta = ws02_session_path(&home, &second_id)
            .expect("second session workspace")
            .join("meta.json");
        assert!(
            second_meta.is_file(),
            "SIGINT shutdown leaves JSONL session metadata durable"
        );

        let requests = provider.requests();
        assert_eq!(requests.len(), 4, "each turn must reach the loopback provider");
        let expected_histories = [
            vec![("user", "first prompt")],
            vec![("user", "second prompt")],
            vec![("user", "first prompt"), ("assistant", "first reply"), ("user", "first continuation")],
            vec![("user", "second prompt"), ("assistant", "second reply"), ("user", "second continuation")],
        ];
        for (request, expected) in requests.iter().zip(expected_histories) {
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, "/v1/chat/completions");
            let body = request.json();
            assert_eq!(body["stream"].as_bool(), Some(true));
            let messages = body["messages"].as_array().expect("provider messages array");
            let actual: Vec<(&str, &str)> = messages
                .iter()
                .map(|message| {
                    (
                        message["role"].as_str().expect("message role"),
                        message["content"].as_str().expect("message content"),
                    )
                })
                .collect();
            assert_eq!(actual, expected, "session histories must remain isolated across restart");
        }
    }

    #[tokio::test]
    async fn no_toml_uses_preset_store_defaults_without_a_global_namespace_lock() {
        let temp = tempfile::tempdir().expect("create isolated temp directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        let other_home = temp.path().join("other-home");
        let other_tmpdir = temp.path().join("other-tmp");
        for directory in [&home, &tmpdir, &other_home, &other_tmpdir] {
            std::fs::create_dir_all(directory).expect("create isolated child directory");
        }
        let default_config = home.join(".rcode").join("shared").join("config.toml");
        assert!(
            !default_config.exists(),
            "default config should be missing before daemon startup"
        );

        let mut first = StdioDaemon::spawn(&home, &tmpdir, None, &[]).await;
        let health = first
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let starter = std::fs::read_to_string(&default_config).expect("read default config starter");
        assert!(
            !starter.trim().is_empty()
                && starter.lines().all(|line| {
                    let line = line.trim();
                    line.is_empty() || line.starts_with('#')
                }),
            "default config starter must be comment-only: {starter}"
        );
        let session_id = create_session(&mut first, 2, "default store").await;
        let meta_path = ws02_session_path(&home, &session_id)
            .expect("default session workspace")
            .join("meta.json");
        let meta: Value = serde_json::from_slice(&std::fs::read(&meta_path).expect("read JSONL session metadata"))
            .expect("parse JSONL session metadata");
        assert_eq!(meta["session_id"].as_str(), Some(session_id.as_str()));
        append_config(
            &default_config,
            "\n[session_store]\nfsync_on_append = true\n",
        );
        let reload = first
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#, 3)
            .await;
        assert!(
            reload["result"]["operation_id"].as_str().is_some(),
            "config.reload returns an operation envelope: {reload}"
        );
        assert_eq!(
            reload["result"]["outcome"]["status"].as_str(),
            Some("Unchanged"),
            "{reload}"
        );

        let mut second_same_home = StdioDaemon::spawn(&home, &tmpdir, None, &[]).await;
        let health = second_same_home
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let second_stdout = second_same_home.terminate("-TERM").await;
        assert_response_ids(&second_stdout, &[1]);

        let mut independent = StdioDaemon::spawn(&other_home, &other_tmpdir, None, &[]).await;
        let health = independent
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let independent_stdout = independent.terminate("-TERM").await;
        assert_response_ids(&independent_stdout, &[1]);

        let health = first
            .request(br#"{"jsonrpc":"2.0","id":4,"method":"health","params":{}}"#, 4)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let first_stdout = first.terminate("-TERM").await;
        assert_response_ids(&first_stdout, &[1, 2, 3, 4]);
        let meta_path = ws02_session_path(&home, &session_id)
            .expect("default session workspace")
            .join("meta.json");
        assert!(
            meta_path.is_file(),
            "default JSONL session metadata remains after clean shutdown"
        );
    }

    #[tokio::test]
    async fn session_store_toml_and_environment_override_preset_defaults() {
        let temp = tempfile::tempdir().expect("create isolated temp directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        let other_home = temp.path().join("other-home");
        let other_tmpdir = temp.path().join("other-tmp");
        for directory in [&home, &tmpdir, &other_home, &other_tmpdir] {
            std::fs::create_dir_all(directory).expect("create isolated child directory");
        }
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let data_dir = temp.path().join("explicit-store");
        write_memory_store_config(&config, &log_file, &data_dir, false);

        let mut memory = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let health = memory
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        create_session(&mut memory, 2, "memory override").await;
        assert!(!data_dir.exists(), "TOML memory backend must not create the JSONL store");
        assert!(ws02_session_paths(&home).is_empty());

        write_memory_store_config(&config, &log_file, &data_dir, true);
        let reload = memory
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#, 3)
            .await;
        assert!(
            reload["result"]["operation_id"].as_str().is_some(),
            "config.reload returns an operation envelope: {reload}"
        );
        assert_eq!(
            reload["result"]["outcome"]["status"].as_str(),
            Some("Applied"),
            "{reload}"
        );
        let memory_stdout = memory.terminate("-TERM").await;
        assert_response_ids(&memory_stdout, &[1, 2, 3]);

        write_memory_store_config(&config, &log_file, &data_dir, false);
        let overrides = [
            ("RCODE__SESSION_STORE__BACKEND", "jsonl"),
            ("RCODE__SESSION_STORE__FSYNC_ON_APPEND", "true"),
        ];
        let mut jsonl = StdioDaemon::spawn(&other_home, &other_tmpdir, Some(&config), &overrides).await;
        let health = jsonl
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let session_id = create_session(&mut jsonl, 2, "environment override").await;
        assert!(
            data_dir.join("sessions").join(&session_id).join("meta.json").is_file(),
            "environment backend must win while honoring the TOML data_dir"
        );
        assert!(ws02_session_paths(&other_home).is_empty());

        write_memory_store_config(&config, &log_file, &data_dir, true);
        let reload = jsonl
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#, 3)
            .await;
        assert!(
            reload["result"]["operation_id"].as_str().is_some(),
            "config.reload returns an operation envelope: {reload}"
        );
        assert_eq!(
            reload["result"]["outcome"]["status"].as_str(),
            Some("Unchanged"),
            "{reload}"
        );
        let jsonl_stdout = jsonl.terminate("-TERM").await;
        assert_response_ids(&jsonl_stdout, &[1, 2, 3]);
    }

    #[tokio::test]
    async fn session_creation_direct_rpc_and_shared_new_command_preserve_directories() {
        let temp = tempfile::tempdir().expect("create isolated session-directory fixture");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        write_config(&config, &log_file);

        let rpc_directory = tmpdir.join("explicit rpc directory");
        let long_directory = tmpdir.join("long command directory");
        let short_directory = tmpdir.join("short command directory");
        for directory in [&rpc_directory, &long_directory, &short_directory] {
            std::fs::create_dir_all(directory).expect("create requested session directory");
        }
        let rpc_directory_resolved =
            std::fs::canonicalize(&rpc_directory).expect("canonicalize RPC session directory");
        let long_directory_resolved =
            std::fs::canonicalize(&long_directory).expect("canonicalize long command directory");
        let short_directory_resolved =
            std::fs::canonicalize(&short_directory).expect("canonicalize short command directory");
        let default_directory =
            std::fs::canonicalize(&tmpdir).expect("canonicalize daemon working directory");
        let directory_text = |directory: &Path| {
            directory
                .to_str()
                .expect("session directory is UTF-8")
                .to_owned()
        };
        let encode_request = |id: u64, method: &str, params: Value| {
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params
            }))
            .expect("encode JSON-RPC request")
        };

        let mut daemon = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;

        let default_request =
            encode_request(1, "session.create", json!({ "title": "RPC default", "metadata": {} }));
        let default = daemon.request(&default_request, 1).await;
        let default_operation = assert_operation_envelope(&default).to_owned();
        let default_session_id = default["result"]["outcome"]["meta"]["session_id"]
            .as_str()
            .expect("default session.create outcome includes session_id")
            .to_owned();
        let explicit_request = encode_request(
            2,
            "session.create",
            json!({
                "title": "RPC explicit",
                "metadata": {},
                "directory": directory_text(&rpc_directory)
            }),
        );
        let explicit = daemon.request(&explicit_request, 2).await;
        let explicit_operation = assert_operation_envelope(&explicit).to_owned();
        let explicit_session_id = explicit["result"]["outcome"]["meta"]["session_id"]
            .as_str()
            .expect("explicit session.create outcome includes session_id")
            .to_owned();

        let long_input = format!(
            "/new --dir \"{}\" \"long title\"",
            directory_text(&long_directory)
        );
        let long_request =
            encode_request(3, "command.execute", json!({ "input": long_input }));
        let long = daemon.request(&long_request, 3).await;
        let long_operation = assert_operation_envelope(&long).to_owned();
        assert_eq!(long["result"]["outcome"]["is_error"], json!(false));

        let short_input = format!(
            "/new \"short title\" -d \"{}\"",
            directory_text(&short_directory)
        );
        let short_request =
            encode_request(4, "command.execute", json!({ "input": short_input }));
        let short = daemon.request(&short_request, 4).await;
        let short_operation = assert_operation_envelope(&short).to_owned();
        assert_eq!(short["result"]["outcome"]["is_error"], json!(false));

        let owner_ids = vec![
            default_operation,
            explicit_operation,
            long_operation,
            short_operation,
        ];
        for index in 0..owner_ids.len() {
            assert!(
                owner_ids[index + 1..].iter().all(|operation_id| {
                    operation_id != &owner_ids[index]
                }),
                "each session action returns its own operation ID"
            );
        }

        let missing_directory = tmpdir.join("missing session directory");
        let invalid_request = encode_request(
            5,
            "session.create",
            json!({
                "title": "invalid directory",
                "metadata": {},
                "directory": directory_text(&missing_directory)
            }),
        );
        let invalid = daemon.request_any(&invalid_request, 5).await;
        assert_eq!(invalid["error"]["code"], json!(-32000));
        assert_eq!(invalid["error"]["message"], json!("Operation failed"));
        let invalid_operation = invalid["error"]["data"]["operation_id"]
            .as_str()
            .expect("invalid session.create retains its owner operation ID");
        assert!(
            owner_ids
                .iter()
                .all(|operation_id| operation_id != invalid_operation)
        );

        let listed = daemon
            .request(
                &encode_request(6, "session.list", json!({})),
                6,
            )
            .await;
        let sessions = listed["result"]
            .as_array()
            .expect("session.list returns active sessions");
        assert_eq!(sessions.len(), 4, "invalid directory creates no live session");
        let long_session_id = sessions
            .iter()
            .find(|session| session["title"] == json!("long title"))
            .and_then(|session| session["session_id"].as_str())
            .expect("/new --dir session appears in session.list")
            .to_owned();
        let short_session_id = sessions
            .iter()
            .find(|session| session["title"] == json!("short title"))
            .and_then(|session| session["session_id"].as_str())
            .expect("/new -d session appears in session.list")
            .to_owned();
        let expected = [
            (
                default_session_id.as_str(),
                "RPC default",
                default_directory.as_path(),
            ),
            (
                explicit_session_id.as_str(),
                "RPC explicit",
                rpc_directory_resolved.as_path(),
            ),
            (
                long_session_id.as_str(),
                "long title",
                long_directory_resolved.as_path(),
            ),
            (
                short_session_id.as_str(),
                "short title",
                short_directory_resolved.as_path(),
            ),
        ];
        for (session_id, title, directory) in expected {
            let session = sessions
                .iter()
                .find(|session| session["session_id"].as_str() == Some(session_id))
                .expect("created session is listed");
            let directory = directory_text(directory);
            assert_eq!(session["title"].as_str(), Some(title));
            assert_eq!(session["directory"].as_str(), Some(directory.as_str()));

            let meta_path = ws02_session_path(&home, session_id)
                .expect("created session workspace")
                .join("meta.json");
            let meta: Value = serde_json::from_slice(
                &std::fs::read(&meta_path).expect("read persisted session metadata"),
            )
            .expect("parse persisted session metadata");
            assert_eq!(meta["directory"].as_str(), Some(directory.as_str()));
        }

        let stored_directories = ws02_session_paths(&home)
            .into_iter()
            .filter(|path| path.is_dir())
            .count();
        assert_eq!(stored_directories, 4, "invalid directory creates no store entry");
        assert!(owner_ids.iter().all(|operation_id| !operation_id.is_empty()));

        let stdout = daemon.terminate("-TERM").await;
        let response_ids = stdout
            .iter()
            .map(|line| parse_jsonrpc_line(line))
            .filter_map(|frame| frame.get("id").and_then(Value::as_u64))
            .collect::<Vec<_>>();
        assert_eq!(response_ids, vec![1, 2, 3, 4, 5, 6]);
    }

    // DMN-API-03 / PROTO-API-12: direct action results and explicit activity routes are independent.

    #[tokio::test]
    async fn model_command_activity_is_session_scoped_and_correlated_over_stdio() {
        let temp = tempfile::tempdir().expect("create isolated model-command directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        write_config(&config, &log_file);

        let mut daemon = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let global_subscribe = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":1,"method":"events.subscribe","params":{"global":true,"events":["activity.completed"]}}"#,
                1,
            )
            .await;
        assert_eq!(global_subscribe["result"]["scope"]["global"].as_bool(), Some(true));
        assert_eq!(
            global_subscribe["result"]["events"][0].as_str(),
            Some("activity.completed")
        );

        let create = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session.create",
            "params": {
                "title": "model command session",
                "metadata": {"custom": "preserved"}
            }
        }))
        .expect("encode session.create request");
        let created = daemon.request(&create, 2).await;
        let session_id = created["result"]["outcome"]["meta"]["session_id"]
            .as_str()
            .expect("session.create operation result meta includes session_id")
            .to_owned();

        let setup_barrier_start = daemon.stdout_lines.len();
        let setup_reload = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#,
                3,
            )
            .await;
        let setup_reload_operation = setup_reload["result"]["operation_id"]
            .as_str()
            .expect("config.reload operation result includes operation_id")
            .to_owned();
        let setup_notifications = daemon
            .activity_notifications_through(setup_barrier_start, &setup_reload_operation)
            .await;
        assert_eq!(
            setup_notifications.last().expect("setup reload completion")["params"]["kind"]
                .as_str(),
            Some("config.reload")
        );

        let global_model_input = "/model \"anthropic/claude-sonnet-4:default\"";
        let model_input =
            "/model \"openai/gpt-4.1:high\" \"anthropic/claude-sonnet-4:default\" \"openai/o3:default\"";
        let global_action_start = daemon.stdout_lines.len();
        let global_model_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "command.execute",
            "params": {"input": global_model_input, "session_id": session_id}
        }))
        .expect("encode global-only model action");
        let global_model = daemon.request(&global_model_request, 4).await;
        let global_model_operation = global_model["result"]["operation_id"]
            .as_str()
            .expect("mutating command returns an operation envelope")
            .to_owned();
        assert_eq!(global_model["result"]["outcome"]["is_error"].as_bool(), Some(false));

        let global_barrier = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":5,"method":"config.reload","params":{}}"#,
                5,
            )
            .await;
        let global_barrier_operation = global_barrier["result"]["operation_id"]
            .as_str()
            .expect("config.reload operation result includes operation_id")
            .to_owned();
        let global_notifications = daemon
            .activity_notifications_through(global_action_start, &global_barrier_operation)
            .await;
        assert_eq!(
            global_notifications.len(),
            1,
            "a global-only selector must not receive session-scoped activity"
        );
        assert_eq!(
            global_notifications[0]["params"]["operation_id"].as_str(),
            Some(global_barrier_operation.as_str())
        );
        assert_ne!(
            global_notifications[0]["params"]["operation_id"].as_str(),
            Some(global_model_operation.as_str())
        );

        let global_unsubscribe = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":6,"method":"events.unsubscribe","params":{"global":true,"events":["activity.completed"]}}"#,
                6,
            )
            .await;
        assert_eq!(global_unsubscribe["result"]["scope"]["global"].as_bool(), Some(true));
        let session_subscribe = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "events.subscribe",
            "params": {
                "session_id": session_id,
                "events": ["activity.completed"]
            }
        }))
        .expect("encode session activity subscription");
        let session_subscribe = daemon.request(&session_subscribe, 7).await;
        assert_eq!(
            session_subscribe["result"]["scope"]["session_id"].as_str(),
            Some(session_id.as_str())
        );

        let session_action_start = daemon.stdout_lines.len();
        let session_model_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "command.execute",
            "params": {"input": model_input, "session_id": session_id}
        }))
        .expect("encode session-scoped model action");
        let session_model = daemon.request(&session_model_request, 8).await;
        let session_model_operation = session_model["result"]["operation_id"]
            .as_str()
            .expect("mutating command returns an operation envelope")
            .to_owned();
        assert_eq!(session_model["result"]["outcome"]["is_error"].as_bool(), Some(false));

        let listed = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":9,"method":"session.list","params":{}}"#,
                9,
            )
            .await;
        let session = listed["result"]
            .as_array()
            .expect("session.list returns active sessions")
            .iter()
            .find(|session| session["session_id"].as_str() == Some(session_id.as_str()))
            .expect("mutated model session remains live");
        assert_eq!(session["metadata"]["custom"].as_str(), Some("preserved"));
        assert_eq!(session["metadata"]["model"].as_str(), Some("openai/gpt-4.1:high"));
        assert_eq!(
            session["metadata"]["model_fallbacks"].as_str(),
            Some("anthropic/claude-sonnet-4:default,openai/o3:default")
        );

        let barrier_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "command.execute",
            "params": {"input": model_input, "session_id": session_id}
        }))
        .expect("encode repeated model action barrier");
        let barrier = daemon.request(&barrier_request, 10).await;
        let barrier_operation = barrier["result"]["operation_id"]
            .as_str()
            .expect("barrier action returns an operation envelope")
            .to_owned();
        let session_notifications = daemon
            .activity_notifications_through(session_action_start, &barrier_operation)
            .await;
        assert_eq!(
            session_notifications.len(),
            2,
            "the session action completes once before the same-topic barrier action"
        );
        assert_eq!(
            session_notifications[0]["params"]["operation_id"].as_str(),
            Some(session_model_operation.as_str())
        );
        assert_eq!(
            session_notifications[0]["params"]["kind"].as_str(),
            Some("session.update_model")
        );
        assert_eq!(
            session_notifications[0]["params"]["status"].as_str(),
            Some("succeeded")
        );
        assert!(session_notifications[0]["params"].get("session_id").is_none());
        assert_eq!(
            session_notifications[1]["params"]["operation_id"].as_str(),
            Some(barrier_operation.as_str())
        );

        let stdout = daemon.terminate("-TERM").await;
        assert_response_ids(&stdout, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    }
    // Spec: DMN-ACC-14 / CCM-ACC-02.
    #[tokio::test]
    async fn config_command_uses_private_presentations_and_loader_operation_ids() {
        let temp = tempfile::tempdir().expect("create isolated config-command directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        write_config(&config, &log_file);

        let mut daemon = StdioDaemon::spawn(
            &home,
            &tmpdir,
            Some(&config),
            &[("RCODE__FRONTEND__DAEMON__MAX_REQUESTS_PER_SECOND", "19")],
        )
        .await;
        let subscription = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":1,"method":"events.subscribe","params":{"global":true,"events":["activity.completed"]}}"#,
                1,
            )
            .await;
        assert_eq!(
            subscription["result"]["scope"]["global"].as_bool(),
            Some(true)
        );

        let listed = daemon
            .request(br#"{"jsonrpc":"2.0","id":2,"method":"command.list","params":{}}"#, 2)
            .await;
        let specs = listed["result"]
            .as_array()
            .expect("command.list returns descriptors");
        assert!(
            !listed.to_string().contains('\u{1b}')
                && !listed.to_string().contains("\\u001b")
                && !listed.to_string().contains("\\u001B")
        );
        for spec in specs {
            assert!(
                spec.get("usage").is_none(),
                "command descriptors must not serialize usage: {spec}"
            );
            assert!(
                !spec.to_string().contains('\u{1b}')
                    && !spec.to_string().contains("\\u001b")
                    && !spec.to_string().contains("\\u001B"),
                "command descriptors must not contain ANSI control bytes: {spec}"
            );
        }
        let config_spec = specs
            .iter()
            .find(|spec| spec["name"] == json!("/config"))
            .expect("registered /config command");
        assert_eq!(config_spec["summary"], json!("inspect or edit configuration"));
        assert!(config_spec.get("usage").is_none());
        let config_value = config_spec["grammar"]["alternatives"]
            .as_array()
            .expect("/config alternatives")
            .iter()
            .flat_map(|alternative| alternative["arguments"].as_array().expect("/config arguments"))
            .find(|argument| argument["name"] == json!("value"))
            .expect("/config value argument");
        assert_eq!(config_value["kind"]["kind"], json!("raw_remainder"));
        assert_eq!(config_value["syntax_label"], json!("raw TOML"));
        let config_path = config_spec["grammar"]["alternatives"]
            .as_array()
            .expect("/config alternatives")
            .iter()
            .flat_map(|alternative| alternative["arguments"].as_array().expect("/config arguments"))
            .find(|argument| argument["name"] == json!("path"))
            .expect("/config path argument");
        assert!(
            config_path.get("syntax_label").is_none(),
            "absent syntax_label must be omitted from the wire"
        );
        let action_descriptions = [
            ("show", "show safe configuration settings"),
            ("status", "show configuration status"),
            ("set", "set a temporary configuration override"),
            ("unset", "remove a temporary configuration override"),
            ("save", "save accepted changes to the active configuration file"),
            ("reload", "reload configuration from disk/environment"),
            ("confirm", "confirm saving changes to the active configuration file"),
        ];
        for (action, description) in action_descriptions {
            let literal = config_spec["grammar"]["alternatives"]
                .as_array()
                .expect("/config alternatives")
                .iter()
                .flat_map(|alternative| alternative["arguments"].as_array().expect("/config arguments"))
                .find(|argument| {
                    argument["kind"]["kind"] == json!("literal")
                        && argument["kind"]["value"] == json!(action)
                })
                .unwrap_or_else(|| panic!("/config literal {action}"));
            assert_eq!(literal["kind"]["description"], json!(description));
        }

        let completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":3,"method":"command.complete","params":{"input":"/"}}"#,
                3,
            )
            .await;
        assert!(completion["result"]["candidates"]
            .as_array()
            .expect("command completion candidates")
            .iter()
            .any(|candidate| candidate["insert_text"] == json!("/config")));

        let help = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":4,"method":"command.execute","params":{"input":"/help"}}"#,
                4,
            )
            .await;
        assert!(help["result"]["content"]
            .as_str()
            .expect("help output")
            .contains("/config"));

        let status = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":5,"method":"command.execute","params":{"input":"/config status"}}"#,
                5,
            )
            .await;
        assert!(status["result"].get("operation_id").is_none());
        assert_eq!(status["result"]["presentation"]["target"], json!("popup"));
        assert!(status["result"]["presentation"]["template"]
            .as_str()
            .is_some_and(|template| !template.is_empty()));
        let status_content = status["result"]["content"]
            .as_str()
            .expect("private config status");
        assert!(status_content.contains("Configuration status:"));
        assert!(status_content.contains("Pending restart paths: none"));
        assert!(status_content.contains("Unsaved entries: 0"));
        assert!(status_content.contains("Unsaved paths: none"));
        assert!(status_content.contains("Saved-but-masked entries: 0"));
        assert!(status_content.contains("Saved-but-masked paths: none"));
        assert!(status_content.contains("Only authorized public paths are listed."));
        assert!(!status_content.contains("19"));
        assert!(!status_content.contains("stdio_ndjson"));
        let activity_start = daemon.stdout_lines.len();

        let set_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "command.execute",
            "params": {
                "input": "/config set frontend.daemon.max_requests_per_second 21"
            }
        }))
        .expect("encode private config mutation");
        let set = daemon.request(&set_request, 6).await;
        let set_operation = assert_operation_envelope(&set).to_owned();
        assert_eq!(set["result"]["outcome"]["presentation"]["target"], json!("message"));
        assert_eq!(set["result"]["outcome"]["is_error"], json!(false));
        let set_content = set["result"]["outcome"]["content"]
            .as_str()
            .expect("private set receipt");
        assert!(!set_content.contains("frontend.daemon.max_requests_per_second"));
        assert!(!set_content.contains("21"));

        let preview = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":7,"method":"command.execute","params":{"input":"/config save"}}"#,
                7,
            )
            .await;
        assert!(preview["result"].get("operation_id").is_none());
        assert_eq!(preview["result"]["presentation"]["target"], json!("popup"));
        let preview_content = preview["result"]["content"]
            .as_str()
            .expect("value-free save preview");
        assert!(preview_content.contains("Save confirmation required:"));
        assert!(preview_content.contains("frontend.daemon.max_requests_per_second"));
        assert!(!preview_content.contains("21"));
        assert!(!preview_content.contains("19"));
        daemon.read_confirmation_ready(7).await;

        let confirm_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "command.execute",
            "params": { "input": "/config save confirm" },
        }))
        .expect("encode token-free config save confirmation");
        let confirm = daemon.request(&confirm_request, 8).await;
        let save_operation = assert_operation_envelope(&confirm).to_owned();
        assert_ne!(set_operation, save_operation);
        assert_eq!(
            confirm["result"]["outcome"]["presentation"]["target"],
            json!("message")
        );
        assert_eq!(confirm["result"]["outcome"]["is_error"], json!(false));
        let save_content = confirm["result"]["outcome"]["content"]
            .as_str()
            .expect("value-free save receipt");
        assert!(!save_content.contains("frontend.daemon.max_requests_per_second"));
        assert!(!save_content.contains("21"));
        let saved_config =
            std::fs::read_to_string(&config).expect("read saved Loader configuration");
        assert!(
            saved_config.contains("max_requests_per_second = 21"),
            "confirmed save persists the masked fixture value"
        );

        let barrier = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":9,"method":"config.reload","params":{}}"#,
                9,
            )
            .await;
        let barrier_operation = assert_operation_envelope(&barrier).to_owned();
        let notifications = daemon
            .activity_notifications_through(activity_start, &barrier_operation)
            .await;
        assert_eq!(notifications.len(), 3);
        assert!(notifications.iter().all(|notification| {
            !notification
                .to_string()
                .contains("frontend.daemon.max_requests_per_second")
        }));
        assert_eq!(
            notifications
                .iter()
                .filter(|notification| notification["params"]["kind"] == json!("config.save"))
                .count(),
            1
        );
        assert_eq!(notifications[0]["params"]["operation_id"], json!(set_operation));
        assert_eq!(notifications[0]["params"]["kind"], json!("config.edit"));
        assert_eq!(notifications[0]["params"]["status"], json!("succeeded"));
        assert_eq!(notifications[1]["params"]["operation_id"], json!(save_operation));
        assert_eq!(notifications[1]["params"]["kind"], json!("config.save"));
        assert_eq!(notifications[1]["params"]["status"], json!("succeeded"));
        assert_eq!(
            notifications[2]["params"]["operation_id"],
            json!(barrier_operation)
        );
        assert_eq!(notifications[2]["params"]["kind"], json!("config.reload"));
        assert_eq!(notifications[2]["params"]["status"], json!("no_op"));
        assert!(notifications
            .iter()
            .all(|notification| notification["params"].get("session_id").is_none()));
        let stdout = daemon.terminate("-TERM").await;
        assert_response_ids(&stdout, &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let readiness_notifications = stdout
            .iter()
            .map(|line| parse_jsonrpc_line(line))
            .filter(|frame| frame["method"] == json!("command.confirmation_ready"))
            .collect::<Vec<_>>();
        assert_eq!(readiness_notifications.len(), 1);
        assert_eq!(readiness_notifications[0]["jsonrpc"], json!("2.0"));
        assert!(readiness_notifications[0].get("id").is_none());
        assert_eq!(
            readiness_notifications[0]["params"],
            json!({ "request_id": 7 })
        );
    }

    // Spec: CCM-API-02 / CCM-ACC-01 / CQC-API-02 / CQC-ACC-09 / DMN-ACC-19.
    #[tokio::test]
    async fn config_show_and_completion_expose_approved_preset_projections_without_sensitive_members() {
        const PRIMARY_PROVIDER: &str = "preset-primary";
        const COMMAND_PROVIDER: &str = "preset-command";
        const SCHEDULE_ID: &str = "preset-schedule";
        const SCHEDULED_SESSION: &str = "preset-scheduled-session";
        const SCHEDULED_PROMPT: &str = "scheduled prompt marker";
        const UNKNOWN_LLM_SETTING: &str = "unexpected_setting";
        const UNKNOWN_LLM_SENTINEL: &str = "unknown-provider-setting-sentinel";
        const HIDDEN_SCHEMA_NAMES: [&str; 6] = [
            "api_key",
            "api_key_env",
            "base_url",
            "native_context_scope",
            "extra_headers",
            "prompt_cache.scope",
        ];
        const FORBIDDEN: [&str; 11] = [
            "sk-preset-literal-secret-sentinel-0123456789",
            "PRESET_SECRET_ENV_SENTINEL",
            "X-Preset-Secret-Header",
            "preset-header-value-sentinel",
            "native-scope-sentinel",
            "cache-scope-sentinel",
            "command-native-scope-sentinel",
            "sentinel-base-url.invalid",
            "sentinel-command-url.invalid",
            "provider-command-secret-sentinel",
            UNKNOWN_LLM_SENTINEL,
        ];

        let temp = tempfile::tempdir().expect("create isolated config-protection directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let schedules = format!(
            "schedules = [{{ id = \"{SCHEDULE_ID}\", session_id = \"{SCHEDULED_SESSION}\", interval_secs = 3600, prompt = \"{SCHEDULED_PROMPT}\", enabled = false }}]\n"
        );
        write_config_with_schedules(
            &config,
            &log_file,
            "type = \"stdio_ndjson\"",
            &schedules,
        );
        // The command-backed api_key resolves during configuration loading; its excluded
        // secret leaf must not hide the provider's approved settings during read-only inspection.
        append_config(
            &config,
            concat!(
                "\n[llm_providers]\n",
                "unexpected_setting = \"unknown-provider-setting-sentinel\"\n",
                "\n[llm_providers.providers.preset-primary]\n",
                "kind = \"openai_compat\"\n",
                "chat_protocol = \"deepseek\"\n",
                "native_context_scope = \"native-scope-sentinel\"\n",
                "prompt_cache = { scope = \"cache-scope-sentinel\", explicit_writes = true }\n",
                "auto_discover = false\n",
                "default_timeout_ms = 4321\n",
                "default_max_retries = 7\n",
                "base_url = \"https://sentinel-base-url.invalid/v1\"\n",
                "api_key = \"sk-preset-literal-secret-sentinel-0123456789\"\n",
                "api_key_env = \"PRESET_SECRET_ENV_SENTINEL\"\n",
                "extra_headers = { \"X-Preset-Secret-Header\" = \"preset-header-value-sentinel\" }\n",
                "models = [{ id = \"manual-model\", display_name = \"Manual Model Display\", context_window = 8192, max_output_tokens = 1024, thinking_levels = [\"low\", \"high\"], vision = true, tool_calling = false }]\n",
                "\n[llm_providers.providers.preset-command]\n",
                "kind = \"openai_compat\"\n",
                "chat_protocol = \"generic\"\n",
                "native_context_scope = \"command-native-scope-sentinel\"\n",
                "base_url = \"https://sentinel-command-url.invalid/v1\"\n",
                "api_key = \"!printf provider-command-secret-sentinel\"\n",
                "auto_discover = false\n",
                "models = [{ id = \\\"local-manual-model\\\" }]\\n",
            ),
        );
        append_config(
            &config,
            concat!(
                "\n[context_management]\n",
                "enable_history = true\n",
                "triggers = [\"usage_threshold\"]\n",
                "strategy_order = [\"incremental_summary\"]\n",
                "threshold = 0.8\n",
                "threshold_tokens = \"120k\"\n",
                "output_reserve_ratio = 0.2\n",
                "recovery_target_ratio = 0.5\n",
                "summary_target = \"@preset\"\n",
            ),
        );

        let mut daemon = StdioDaemon::spawn(
            &home,
            &tmpdir,
            Some(&config),
            &[("RCODE__FRONTEND__DAEMON__MAX_REQUESTS_PER_SECOND", "19")],
        )
        .await;

        let contains_candidate = |candidates: &[Value], needle: &str| {
            candidates.iter().any(|candidate| {
                candidate["insert_text"]
                    .as_str()
                    .is_some_and(|text| text.contains(needle))
                    || candidate["label"]
                        .as_str()
                        .is_some_and(|text| text.contains(needle))
            })
        };

        let daemon_completion = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "command.complete",
                    "params": { "input": "/config set frontend.daemon." }
                }))
                .expect("encode daemon completion request"),
                1,
            )
            .await;
        let candidates = daemon_completion["result"]["candidates"]
            .as_array()
            .expect("daemon completion candidates");
        assert!(contains_candidate(
            candidates,
            "frontend.daemon.max_requests_per_second"
        ));
        assert!(contains_candidate(candidates, "frontend.daemon.transport"));
        assert!(contains_candidate(candidates, "frontend.daemon.schedules"));
        assert!(
            !contains_candidate(candidates, SCHEDULE_ID),
            "schedule identifiers are dynamic and must stay out of completion"
        );

        let providers_completion = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "command.complete",
                    "params": { "input": "/config set llm_providers." }
                }))
                .expect("encode providers completion request"),
                2,
            )
            .await;
        let provider_candidates = providers_completion["result"]["candidates"]
            .as_array()
            .expect("providers completion candidates");
        assert!(contains_candidate(
            provider_candidates,
            "llm_providers.providers"
        ));
        for forbidden in [PRIMARY_PROVIDER, COMMAND_PROVIDER, "manual-model", "local-manual-model"] {
            assert!(
                !contains_candidate(provider_candidates, forbidden),
                "dynamic provider members must stay out of completion: {providers_completion}"
            );
        }
        for hidden in HIDDEN_SCHEMA_NAMES {
            assert!(
                !contains_candidate(provider_candidates, hidden),
                "hidden provider schema member {hidden} must stay out of completion: {providers_completion}"
            );
        }
        assert!(
            !contains_candidate(provider_candidates, UNKNOWN_LLM_SETTING)
                && !contains_candidate(provider_candidates, UNKNOWN_LLM_SENTINEL),
            "unrecognized provider settings must stay out of completion: {providers_completion}"
        );
        for forbidden in FORBIDDEN {
            assert!(
                !contains_candidate(provider_candidates, forbidden),
                "completion leaked sentinel {forbidden}: {providers_completion}"
            );
        }

        let dynamic_providers_completion = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "command.complete",
                    "params": { "input": "/config set llm_providers.providers." }
                }))
                .expect("encode dynamic providers completion request"),
                3,
            )
            .await;
        if let Some(candidates) = dynamic_providers_completion["result"]["candidates"].as_array() {
            for forbidden in [
                PRIMARY_PROVIDER,
                COMMAND_PROVIDER,
                "manual-model",
                "local-manual-model",
            ] {
                assert!(
                    !contains_candidate(candidates, forbidden),
                    "dynamic provider members must stay out of completion: {dynamic_providers_completion}"
                );
            }
            for hidden in HIDDEN_SCHEMA_NAMES {
                assert!(
                    !contains_candidate(candidates, hidden),
                    "hidden provider schema member {hidden} must stay out of completion: {dynamic_providers_completion}"
                );
            }
            assert!(
                !contains_candidate(candidates, UNKNOWN_LLM_SETTING)
                    && !contains_candidate(candidates, UNKNOWN_LLM_SENTINEL),
                "unrecognized provider settings must stay out of completion: {dynamic_providers_completion}"
            );
            for forbidden in FORBIDDEN {
                assert!(
                    !contains_candidate(candidates, forbidden),
                    "completion leaked sentinel {forbidden}: {dynamic_providers_completion}"
                );
            }
        }

        let dynamic_schedules_completion = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "command.complete",
                    "params": { "input": "/config set frontend.daemon.schedules." }
                }))
                .expect("encode dynamic schedules completion request"),
                4,
            )
            .await;
        if let Some(candidates) = dynamic_schedules_completion["result"]["candidates"].as_array() {
            assert!(
                !contains_candidate(candidates, SCHEDULE_ID),
                "schedule identifiers are dynamic and must stay out of completion: {dynamic_schedules_completion}"
            );
        }

        let safe_show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "command.execute",
                    "params": {
                        "input": "/config show frontend.daemon.max_requests_per_second"
                    }
                }))
                .expect("encode safe show request"),
                5,
            )
            .await;
        assert!(safe_show["result"].get("operation_id").is_none());
        assert_eq!(safe_show["result"]["presentation"]["target"], json!("popup"));
        assert_eq!(
            safe_show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let safe_content = safe_show["result"]["content"]
            .as_str()
            .expect("safe configuration show");
        assert!(safe_content.contains("[frontend.daemon]"), "{safe_content}");
        assert!(
            safe_content.contains("max_requests_per_second"),
            "{safe_content}"
        );
        assert!(safe_content.contains("19"), "{safe_content}");
        assert!(!safe_content.contains("<hidden>"), "{safe_content}");
        assert!(
            !safe_content.contains(UNKNOWN_LLM_SETTING),
            "{safe_content}"
        );

        let transport_show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "command.execute",
                    "params": { "input": "/config show frontend.daemon.transport" }
                }))
                .expect("encode daemon transport show request"),
                6,
            )
            .await;
        assert!(transport_show["result"].get("operation_id").is_none());
        assert_eq!(
            transport_show["result"]["presentation"]["target"],
            json!("popup")
        );
        assert_eq!(
            transport_show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let transport_content = transport_show["result"]["content"]
            .as_str()
            .expect("daemon transport show");
        assert_has_line(
            transport_content,
            "transport = <table> (default: <table>; apply: restart; source: file)",
        );
        assert_has_line(
            transport_content,
            "> [frontend.daemon.transport] (effective: file)",
        );
        assert_has_line(transport_content, "> type = \"stdio_ndjson\"");
        assert_has_line(
            transport_content,
            "> [frontend.daemon.transport] (default)",
        );
        assert_has_line(transport_content, "> type = \"tcp_loopback\"");
        assert_has_line(transport_content, "> port = 7878");
        assert!(
            !transport_content.contains("<hidden>") && !transport_content.contains("<withheld>"),
            "approved transport must not be masked or withheld: {transport_content}"
        );

        let schedules_show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "command.execute",
                    "params": { "input": "/config show frontend.daemon.schedules" }
                }))
                .expect("encode daemon schedules show request"),
                7,
            )
            .await;
        assert!(schedules_show["result"].get("operation_id").is_none());
        assert_eq!(
            schedules_show["result"]["presentation"]["target"],
            json!("popup")
        );
        assert_eq!(
            schedules_show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let schedules_content = schedules_show["result"]["content"]
            .as_str()
            .expect("daemon schedules show");
        assert_has_line(
            schedules_content,
            "schedules = <array of tables> (default: []; apply: immediate; source: file)",
        );
        assert_has_line(
            schedules_content,
            "> [[frontend.daemon.schedules]] (effective: file)",
        );
        assert_has_line(schedules_content, &format!("> id = \"{SCHEDULE_ID}\""));
        assert_has_line(
            schedules_content,
            &format!("> session_id = \"{SCHEDULED_SESSION}\""),
        );
        assert_has_line(schedules_content, "> interval_secs = 3600");
        assert_has_line(
            schedules_content,
            &format!("> prompt = \"{SCHEDULED_PROMPT}\""),
        );
        assert_has_line(schedules_content, "> enabled = false");
        assert!(
            !schedules_content.contains("<hidden>") && !schedules_content.contains("<withheld>"),
            "approved schedules must not be masked or withheld: {schedules_content}"
        );

        let providers_show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "command.execute",
                    "params": { "input": "/config show llm_providers" }
                }))
                .expect("encode providers show request"),
                8,
            )
            .await;
        assert!(providers_show["result"].get("operation_id").is_none());
        assert_eq!(
            providers_show["result"]["presentation"]["target"],
            json!("popup")
        );
        assert_eq!(
            providers_show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let providers_content = providers_show["result"]["content"]
            .as_str()
            .expect("providers show");
        let (providers_safe, protected_providers) = providers_content
            .split_once("Protected settings:")
            .unwrap_or_else(|| {
                panic!("providers show must include Protected settings: {providers_content}")
            });
        assert_eq!(
            providers_content.matches("Protected settings:").count(),
            1
        );
        assert!(
            providers_safe.contains("[llm_providers]"),
            "{providers_content}"
        );
        assert_has_line(
            providers_safe,
            "providers = <table> (default: <table>; apply: next use; source: file)",
        );
        assert_has_line(
            providers_safe,
            "> [llm_providers.providers] (effective: file)",
        );
        assert_has_line(providers_safe, "> preset-command = <table>");
        assert_has_line(providers_safe, "> preset-primary = <table>");
        assert_has_line(
            providers_safe,
            "> > [llm_providers.providers.preset-command] (effective: file)",
        );
        assert_has_line(
            providers_safe,
            "> > [llm_providers.providers.preset-primary] (effective: file)",
        );
        assert_has_line(
            providers_safe,
            "> > > [llm_providers.providers.preset-command.prompt_cache] (effective: file)",
        );
        assert_has_line(
            providers_safe,
            "> > > [llm_providers.providers.preset-primary.prompt_cache] (effective: file)",
        );
        assert_has_line(
            providers_safe,
            "> > > [[llm_providers.providers.preset-command.models]] (effective: file)",
        );
        assert_has_line(
            providers_safe,
            "> > > [[llm_providers.providers.preset-primary.models]] (effective: file)",
        );
        for expected in [
            "> > kind = \"openai_compat\"",
            "> > chat_protocol = \"deepseek\"",
            "> > chat_protocol = \"generic\"",
            "> > thinking_source = \"live_first\"",
            "> > auto_discover = false",
            "> > default_timeout_ms = 4321",
            "> > default_max_retries = 7",
            "> > default_timeout_ms = absent",
            "> > default_max_retries = absent",
            "> > prompt_cache = <table>",
            "> > models = <array of tables>",
            "> > > explicit_writes = true",
            "> > > explicit_writes = false",
            "> > > id = \"manual-model\"",
            "> > > display_name = \"Manual Model Display\"",
            "> > > context_window = 8192",
            "> > > max_output_tokens = 1024",
            "> > > thinking_levels = [\"low\", \"high\"]",
            "> > > vision = true",
            "> > > tool_calling = false",
            "> > > id = \"local-manual-model\"",
        ] {
            assert_has_line(providers_safe, expected);
        }
        for forbidden in [
            "api_key",
            "api_key_env",
            "base_url",
            "extra_headers",
            "native_context_scope",
            "scope",
            "https://",
            "!printf",
        ] {
            assert!(
                !providers_safe.contains(forbidden),
                "provider safe projection leaked unapproved member {forbidden}: {providers_safe}"
            );
        }
        assert!(
            !providers_safe.contains(UNKNOWN_LLM_SETTING)
                && !providers_safe.contains(UNKNOWN_LLM_SENTINEL),
            "unrecognized provider setting must not appear as a safe setting: {providers_safe}"
        );
        assert!(
            !providers_safe.contains("<hidden>") && !providers_safe.contains("<withheld>"),
            "approved provider projection, including the command-secret provider, must stay visible: {providers_safe}"
        );
        let command_protected =
            protected_section(protected_providers, "[llm_providers.providers.preset-command]");
        let primary_protected =
            protected_section(protected_providers, "[llm_providers.providers.preset-primary]");
        let llm_protected = protected_section(protected_providers, "[llm_providers]");
        assert_has_line(
            llm_protected,
            &format!("{UNKNOWN_LLM_SETTING} = <hidden>"),
        );
        assert!(
            !llm_protected.contains(UNKNOWN_LLM_SENTINEL)
                && !protected_providers.contains(UNKNOWN_LLM_SENTINEL),
            "unrecognized provider setting value must never be disclosed: {protected_providers}"
        );
        for protected in [command_protected, primary_protected] {
            assert_has_line(protected, "api_key = <hidden>");
            assert_has_line(protected, "api_key_env = <hidden>");
            assert_has_line(protected, "base_url = <hidden>");
            assert_has_line(protected, "extra_headers = <hidden>");
            assert_has_line(protected, "native_context_scope = <hidden>");
        }
        for provider in [COMMAND_PROVIDER, PRIMARY_PROVIDER] {
            let scope_protected = protected_section(
                protected_providers,
                &format!("[llm_providers.providers.{provider}.prompt_cache]"),
            );
            assert_has_line(scope_protected, "scope = <hidden>");
        }
        assert!(
            !protected_providers.contains("X-Preset-Secret-Header"),
            "header names must never be disclosed: {protected_providers}"
        );
        assert!(
            !protected_providers.contains("<withheld>"),
            "protected schema names must use fixed hidden markers: {protected_providers}"
        );
        for forbidden in FORBIDDEN {
            assert!(
                !providers_content.contains(forbidden),
                "provider projection leaked sentinel {forbidden}: {providers_content}"
            );
        }

        let context_show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "command.execute",
                    "params": { "input": "/config show context_management" }
                }))
                .expect("encode context management show request"),
                9,
            )
            .await;
        assert!(context_show["result"].get("operation_id").is_none());
        assert_eq!(
            context_show["result"]["presentation"]["target"],
            json!("popup")
        );
        assert_eq!(
            context_show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let context_content = context_show["result"]["content"]
            .as_str()
            .expect("context management show");
        assert!(
            !context_content.contains("context_management = "),
            "context_management must show individual settings, not one section row: {context_content}"
        );
        for field in [
            "enable_history",
            "triggers",
            "strategy_order",
            "threshold",
            "threshold_tokens",
            "output_reserve_ratio",
            "recovery_target_ratio",
            "summary_target",
        ] {
            let prefix = format!("{field} = ");
            let row = context_content
                .lines()
                .find(|line| line.starts_with(&prefix))
                .unwrap_or_else(|| {
                    panic!("missing context_management.{field} row: {context_content}")
                });
            assert!(
                row.contains("apply: next use"),
                "context_management.{field} must apply at next use: {row}"
            );
            assert!(
                row.contains("source: file"),
                "context_management.{field} must report the file source: {row}"
            );
        }

        let stdout = daemon.terminate("-TERM").await;
        assert_response_ids(&stdout, &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        for line in &stdout {
            for forbidden in FORBIDDEN {
                assert!(
                    !line.contains(forbidden),
                    "daemon stdout leaked sentinel {forbidden}: {line}"
                );
            }
        }
    }

    // Spec: CCM-API-02 / CQC-API-02 / CFG-API-09.
    #[tokio::test]
    async fn config_show_public_restart_setting_reports_effective_pending_and_origin() {
        let temp = tempfile::tempdir().expect("create isolated config-show directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let toml_store = temp.path().join("vault-from-toml.db");
        let env_store = temp.path().join("vault-from-env.db");
        let desired_store = temp.path().join("vault-desired.db");
        write_config(&config, &log_file);
        let toml_literal = serde_json::to_string(&toml_store.to_string_lossy())
            .expect("serialize TOML vault store path");
        append_config(
            &config,
            &format!("\n[vault]\nstore_path = {toml_literal}\n"),
        );
        let env_store_text = env_store.to_string_lossy().into_owned();
        let mut daemon = StdioDaemon::spawn(
            &home,
            &tmpdir,
            Some(&config),
            &[("RCODE__VAULT__STORE_PATH", env_store_text.as_str())],
        )
        .await;

        let desired_literal = serde_json::to_string(&desired_store.to_string_lossy())
            .expect("serialize desired vault store path");
        let set_input = format!("/config set vault.store_path {desired_literal}");
        let set = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "command.execute",
                    "params": { "input": set_input }
                }))
                .expect("encode restart setting mutation"),
                1,
            )
            .await;
        let _operation_id = assert_operation_envelope(&set).to_owned();
        assert_eq!(set["result"]["outcome"]["is_error"], json!(false), "{set}");

        let show = daemon
            .request(
                &serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "command.execute",
                    "params": { "input": "/config show vault." }
                }))
                .expect("encode trailing-dot config show request"),
                2,
            )
            .await;
        assert!(show["result"].get("operation_id").is_none(), "{show}");
        assert_eq!(show["result"]["presentation"]["target"], json!("popup"));
        assert_eq!(
            show["result"]["presentation"]["quote_blocks"],
            json!(true)
        );
        let content = show["result"]["content"]
            .as_str()
            .expect("safe public restart setting show");
        let env_literal = serde_json::to_string(&env_store_text)
            .expect("serialize environment vault store path");
        let store_row = content
            .lines()
            .find(|line| line.starts_with("store_path = "))
            .unwrap_or_else(|| panic!("missing store_path row: {content}"));
        assert!(
            store_row.starts_with(&format!("store_path = {env_literal}")),
            "effective environment value must be shown: {store_row}"
        );
        assert!(
            store_row.contains("apply: restart"),
            "restart timing must be shown: {store_row}"
        );
        assert!(
            store_row.contains(&format!("; pending: {desired_literal}")),
            "pending desired overlay value must be shown: {store_row}"
        );
        assert!(
            store_row.contains(&format!("; origin: {toml_literal}")),
            "origin lower supplier value must be shown: {store_row}"
        );
        assert!(
            !store_row.contains("<withheld>"),
            "owner-approved restart values must not be withheld: {store_row}"
        );
        assert!(
            !content.contains("Protected settings:")
                && !content.contains("stdio_ndjson")
                && !content.contains("Field:"),
            "vault selector must not disclose unrelated protected or error details: {content}"
        );

        let stdout = daemon.terminate("-TERM").await;
        assert_response_ids(&stdout, &[1, 2]);
    }

    // Spec: DMN-API-03 / PROTO-API-05 / PROTO-API-08 / PROTO-API-12.
    // Spec: DMN-ACC-20 / DMN-ACC-21.
    #[tokio::test]
    async fn registered_model_catalog_commands_and_completion_are_sessionless() {
        let temp = tempfile::tempdir().expect("create isolated model catalog directory");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create temporary HOME");
        std::fs::create_dir_all(&tmpdir).expect("create temporary TMPDIR");
        let config = temp.path().join("rcode.toml");
        let log_file = temp.path().join("observability.log");
        let catalog_server = MockServer::start(vec![Reply::json(json!({
            "data": [{"id": "remote-model"}]
        }))])
        .await;
        write_config(&config, &log_file);
        let base_url = serde_json::to_string(&format!("{}/v1", catalog_server.base_url()))
            .expect("serialize loopback catalog URL for TOML");
        append_config(
            &config,
            &format!(
                "\n[llm_providers.providers.openai]\n\
                 kind = \"openai_compat\"\n\
                 base_url = {base_url}\n\
                 auto_discover = false\n\
                 models = [{{ id = \"manual-model\", display_name = \"Manual Model\", context_window = 8192 }}]\n"
            ),
        );

        let mut daemon = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let command_start = daemon.stdout_lines.len();
        let commands = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":1,"method":"command.list","params":{}}"#,
                1,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[command_start..]);
        let command_specs = commands["result"]
            .as_array()
            .expect("command.list descriptors");
        assert!(
            !commands.to_string().contains('\u{1b}')
                && !commands.to_string().contains("\\u001b")
                && !commands.to_string().contains("\\u001B")
        );
        for spec in command_specs {
            assert!(
                spec.get("usage").is_none(),
                "command descriptors must not serialize usage: {spec}"
            );
            assert!(
                !spec.to_string().contains('\u{1b}')
                    && !spec.to_string().contains("\\u001b")
                    && !spec.to_string().contains("\\u001B"),
                "command descriptors must not contain ANSI control bytes: {spec}"
            );
        }
        let model_spec = command_specs
            .iter()
            .find(|spec| spec["name"] == json!("/model"))
            .expect("registered /model command");
        assert_eq!(
            model_spec["summary"],
            json!("inspect/update session overrides or browse/refresh the catalog")
        );
        let model_arguments = model_spec["grammar"]["alternatives"]
            .as_array()
            .expect("/model alternatives")
            .iter()
            .flat_map(|alternative| alternative["arguments"].as_array().expect("/model arguments"))
            .collect::<Vec<_>>();
        let model_ls = model_arguments
            .iter()
            .copied()
            .find(|argument| {
                argument["name"] == json!("action") && argument["kind"]["value"] == json!("ls")
            })
            .expect("/model ls subcommand");
        assert_eq!(
            model_ls["kind"]["description"],
            json!("List providers or browse their models")
        );
        let model_literals = model_arguments
            .iter()
            .copied()
            .filter(|argument| argument["kind"]["kind"] == json!("literal"))
            .map(|argument| {
                (
                    argument["kind"]["value"].as_str().expect("literal value"),
                    argument["kind"]["description"]
                        .as_str()
                        .expect("literal description"),
                )
            })
            .collect::<Vec<_>>();
        for (value, description) in [
            ("ls", "List providers or browse their models"),
            ("--all", "Show models from all providers"),
            ("refresh", "Refresh the model catalog"),
            ("reset", "Copy the current default model and fallbacks"),
            ("fallbacks", "Set, clear, or reset fallback models"),
            ("clear", "Clear fallback models to an empty list"),
            ("reset", "Copy the current default fallback models"),
        ] {
            assert!(
                model_literals
                    .iter()
                    .any(|(candidate, candidate_description)| {
                        *candidate == value && *candidate_description == description
                    }),
                "/model literal {value} must carry its canonical description"
            );
        }
        let model_token = model_arguments
            .iter()
            .copied()
            .find(|argument| argument["name"] == json!("model"))
            .expect("/model model argument");
        assert_eq!(model_token["syntax_label"], json!("provider/model:level"));
        let fallback_token = model_arguments
            .iter()
            .copied()
            .find(|argument| argument["name"] == json!("fallback"))
            .expect("/model fallback argument");
        assert_eq!(fallback_token["syntax_label"], json!("provider/model:level"));
        let csv_token = model_arguments
            .iter()
            .copied()
            .find(|argument| {
                argument["name"] == json!("fallback_specs")
                    && argument["kind"]["kind"] == json!("token")
            })
            .expect("/model CSV fallback argument");
        assert_eq!(
            csv_token["syntax_label"],
            json!("provider/model:level,...")
        );
        let provider_token = model_arguments
            .iter()
            .copied()
            .find(|argument| argument["name"] == json!("provider"))
            .expect("/model provider argument");
        assert!(
            provider_token.get("syntax_label").is_none(),
            "absent syntax_label must be omitted from the wire"
        );
        let new_spec = command_specs
            .iter()
            .find(|spec| spec["name"] == json!("/new"))
            .expect("registered /new command");
        assert_eq!(new_spec["summary"], json!("create a new session"));
        assert_eq!(
            new_spec["grammar"]["alternatives"][0]["options"][0]["description"],
            json!("Set the working directory for the new session")
        );
        assert!(
            new_spec["grammar"]["alternatives"][0]["arguments"][0]
                .get("syntax_label")
                .is_none(),
            "absent syntax_label must be omitted from the wire"
        );

        let provider_completion_start = daemon.stdout_lines.len();
        let provider_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":2,"method":"command.complete","params":{"input":"/model openai"}}"#,
                2,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[provider_completion_start..]);
        let provider_stop = provider_completion["result"]["candidates"]
            .as_array()
            .expect("provider-boundary completion candidates")
            .iter()
            .find(|candidate| candidate["insert_text"] == json!("openai/"))
            .expect("provider completion stops after the slash");
        assert_eq!(provider_stop["trailing_space"], json!(false));
        assert_eq!(provider_stop["description"], json!("Choose a model"));

        let model_completion_start = daemon.stdout_lines.len();
        let model_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":3,"method":"command.complete","params":{"input":"/model openai/"}}"#,
                3,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[model_completion_start..]);
        let model_stop = model_completion["result"]["candidates"]
            .as_array()
            .expect("model-boundary completion candidates")
            .iter()
            .find(|candidate| {
                candidate["insert_text"] == json!("openai/manual-model:")
            })
            .expect("model completion stops after the colon");
        assert_eq!(model_stop["trailing_space"], json!(false));
        assert_eq!(
            model_stop["description"],
            json!("Choose a thinking level")
        );

        let primary_input = "/model openai/manual-model:";
        let primary_completion_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "command.complete",
            "params": {"input": primary_input}
        }))
        .expect("encode model level completion request");
        let primary_completion_start = daemon.stdout_lines.len();
        let primary_completion = daemon.request(&primary_completion_request, 4).await;
        assert_no_notifications(&daemon.stdout_lines[primary_completion_start..]);
        let primary_result = &primary_completion["result"];
        let primary_candidates = primary_result["candidates"]
            .as_array()
            .expect("model level completion candidates");
        let primary_candidate = primary_candidates
            .iter()
            .find(|candidate| {
                candidate["insert_text"] == json!("openai/manual-model:default")
            })
            .expect("model level completion candidate");
        assert!(primary_candidates
            .iter()
            .any(|candidate| candidate["insert_text"] == json!("openai/manual-model:auto")));
        let primary_start = primary_input
            .rfind("openai/manual-model:")
            .expect("model level prefix");
        assert_eq!(
            primary_result["replace_range"],
            json!([primary_start, primary_input.len()])
        );
        let completed_primary = format!(
            "{}{}{}",
            &primary_input[..primary_start],
            primary_candidate["insert_text"].as_str().expect("model insertion"),
            &primary_input[primary_input.len()..]
        );
        assert_eq!(completed_primary, "/model openai/manual-model:default");

        let csv_provider_completion_start = daemon.stdout_lines.len();
        let csv_provider_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":5,"method":"command.complete","params":{"input":"/model fallbacks openai"}}"#,
                5,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[csv_provider_completion_start..]);
        let csv_provider_stop = csv_provider_completion["result"]["candidates"]
            .as_array()
            .expect("CSV provider-boundary completion candidates")
            .iter()
            .find(|candidate| candidate["insert_text"] == json!("openai/"))
            .expect("CSV provider completion stops after the slash");
        assert_eq!(csv_provider_stop["trailing_space"], json!(false));

        let csv_model_completion_start = daemon.stdout_lines.len();
        let csv_model_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":6,"method":"command.complete","params":{"input":"/model fallbacks openai/"}}"#,
                6,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[csv_model_completion_start..]);
        let csv_model_stop = csv_model_completion["result"]["candidates"]
            .as_array()
            .expect("CSV model-boundary completion candidates")
            .iter()
            .find(|candidate| {
                candidate["insert_text"] == json!("openai/manual-model:")
            })
            .expect("CSV model completion stops after the colon");
        assert_eq!(csv_model_stop["trailing_space"], json!(false));

        let csv_input =
            "/model fallbacks openai/manual-model:default,openai/manual-model:";
        let csv_completion_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "command.complete",
            "params": {"input": csv_input}
        }))
        .expect("encode CSV model level completion request");
        let csv_completion_start = daemon.stdout_lines.len();
        let csv_completion = daemon.request(&csv_completion_request, 7).await;
        assert_no_notifications(&daemon.stdout_lines[csv_completion_start..]);
        let csv_result = &csv_completion["result"];
        let csv_start = csv_input
            .rfind("openai/manual-model:")
            .expect("CSV model level prefix");
        assert_eq!(
            csv_result["replace_range"],
            json!([csv_start, csv_input.len()])
        );
        let csv_candidate = csv_result["candidates"]
            .as_array()
            .expect("CSV model level completion candidates")
            .iter()
            .find(|candidate| {
                candidate["insert_text"] == json!("openai/manual-model:default")
            })
            .expect("CSV model level completion candidate");
        let completed_csv = format!(
            "{}{}{}",
            &csv_input[..csv_start],
            csv_candidate["insert_text"]
                .as_str()
                .expect("CSV model insertion"),
            &csv_input[csv_input.len()..]
        );
        assert_eq!(
            completed_csv,
            "/model fallbacks openai/manual-model:default,openai/manual-model:default"
        );

        let ls_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "command.execute",
            "params": {"input": "/model ls --all"}
        }))
        .expect("encode sessionless /model ls request");
        let listing_start = daemon.stdout_lines.len();
        let listing = daemon.request(&ls_request, 8).await;
        assert_no_notifications(&daemon.stdout_lines[listing_start..]);
        assert!(listing["result"].get("operation_id").is_none());
        assert_eq!(listing["result"]["is_error"], json!(false));
        let listing_presentation = &listing["result"]["presentation"];
        assert_eq!(listing_presentation["target"], json!("popup"));
        let listing_content = listing_presentation["template"]
            .as_str()
            .expect("/model ls --all returns a safe popup template");
        let plain_text = listing["result"]["content"]
            .as_str()
            .expect("/model ls --all returns a plain-text fallback");
        assert!(listing_content.contains("manual-model"));
        assert!(plain_text.contains("manual-model"));
        assert!(!listing_content.contains(&catalog_server.base_url()));
        assert!(!plain_text.contains(&catalog_server.base_url()));
        assert_eq!(catalog_server.request_count(), 0, "reads do not discover models");

        let subscribe_start = daemon.stdout_lines.len();
        let subscribe = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":9,"method":"events.subscribe","params":{"global":true,"events":["models.updated","operation.message","activity.completed"]}}"#,
                9,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[subscribe_start..]);
        let source_id = subscribe["result"]["source_id"]
            .as_str()
            .expect("operation.message selector has a trusted source ID")
            .to_owned();
        assert!(source_id.starts_with("rpc:"));
        let repeated_subscribe_start = daemon.stdout_lines.len();
        let repeated_subscribe = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":10,"method":"events.subscribe","params":{"global":true,"events":["models.updated","operation.message","activity.completed"]}}"#,
                10,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[repeated_subscribe_start..]);
        assert_eq!(repeated_subscribe["result"]["source_id"], json!(source_id));

        let refresh_start = daemon.stdout_lines.len();
        let refresh_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "command.execute",
            "params": {"input": "/model refresh"}
        }))
        .expect("encode sessionless /model refresh request");
        let refresh = daemon.request(&refresh_request, 11).await;
        let operation_id = assert_operation_envelope(&refresh).to_owned();
        assert_eq!(refresh["result"]["outcome"]["is_error"], json!(false));

        let refresh_notifications = daemon
            .notifications_since(
                refresh_start,
                &["models.updated", "operation.message", "activity.completed"],
                3,
            )
            .await;
        assert_eq!(
            refresh_notifications.len(),
            3,
            "one refresh publishes one update, activity, and summary"
        );
        let update_index = refresh_notifications
            .iter()
            .position(|notification| notification["method"] == "models.updated")
            .expect("refresh publishes one model update");
        let message_index = refresh_notifications
            .iter()
            .position(|notification| notification["method"] == "operation.message")
            .expect("refresh publishes one aggregate summary");
        let activity_index = refresh_notifications
            .iter()
            .position(|notification| notification["method"] == "activity.completed")
            .expect("refresh publishes one root activity");
        assert!(
            update_index < message_index,
            "committed catalog updates precede the aggregate summary"
        );
        let update = &refresh_notifications[update_index];
        assert_eq!(
            update["params"],
            json!({"provider_id": "openai", "generation": 1, "count": 2})
        );
        let message = &refresh_notifications[message_index]["params"];
        let activity = &refresh_notifications[activity_index]["params"];
        assert_eq!(message["operation_id"].as_str(), Some(operation_id.as_str()));
        assert_eq!(message["source_id"], json!(source_id));
        assert_eq!(message["kind"], json!("model.catalog.refresh"));
        assert_eq!(message["status"], json!("succeeded"));
        assert_eq!(
            activity,
            &json!({
                "operation_id": operation_id.as_str(),
                "kind": "model.catalog.refresh",
                "status": "succeeded"
            })
        );
        let message_content = message["content"]
            .as_str()
            .expect("safe catalog refresh summary");
        assert!(!message_content.contains("openai"));
        assert!(!message_content.contains("manual-model"));
        assert!(!message_content.contains("remote-model"));
        assert!(!message_content.contains(&catalog_server.base_url()));
        assert!(refresh_notifications
            .iter()
            .all(|notification| notification["params"].get("session_id").is_none()));
        assert_eq!(catalog_server.request_count(), 1);
        let requests = catalog_server.requests();
        let request = &requests[0];
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/v1/models");

        let health_start = daemon.stdout_lines.len();
        let health = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":12,"method":"health","params":{}}"#,
                12,
            )
            .await;
        assert_eq!(health["result"]["status"], json!("ok"));
        assert_no_notifications(&daemon.stdout_lines[health_start..]);
        let model_action_start = daemon.stdout_lines.len();
        let model_action_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":13,"method":"command.complete","params":{"input":"/model "}}"#,
                13,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[model_action_start..]);
        let model_ls_completion = model_action_completion["result"]["candidates"]
            .as_array()
            .expect("/model action completion candidates")
            .iter()
            .find(|candidate| candidate["insert_text"] == json!("ls"))
            .expect("/model ls completion");
        assert_eq!(
            model_ls_completion["description"],
            json!("List providers or browse their models")
        );

        let directory_option_start = daemon.stdout_lines.len();
        let directory_option_completion = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":14,"method":"command.complete","params":{"input":"/new - "}}"#,
                14,
            )
            .await;
        assert_no_notifications(&daemon.stdout_lines[directory_option_start..]);
        let option_candidates = directory_option_completion["result"]["candidates"]
            .as_array()
            .expect("/new option completion candidates");
        for spelling in ["--dir", "-d"] {
            let option = option_candidates
                .iter()
                .find(|candidate| candidate["insert_text"] == json!(spelling))
                .unwrap_or_else(|| panic!("/new completion includes {spelling}"));
            assert_eq!(
                option["description"],
                json!("Set the working directory for the new session")
            );
        }

        let stdout = daemon.terminate("-TERM").await;
        assert_response_ids(&stdout, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]);
    }

    // Spec: CTX-API-06, DMN-ACC-02, DMN-EXC-03, PROTO-API-01, PROTO-API-12.
    #[tokio::test]
    async fn stdio_daemon_real_png_turn_respects_frame_limit_and_records_provider_store() {
        let temp = tempfile::tempdir().expect("create isolated real PNG directory");
        let limited_home = temp.path().join("limited-home");
        let limited_tmp = temp.path().join("limited-tmp");
        let home = temp.path().join("home");
        let tmpdir = temp.path().join("tmp");
        for directory in [&limited_home, &limited_tmp, &home, &tmpdir] {
            std::fs::create_dir_all(directory).expect("create isolated real PNG directory");
        }
        let limited_config = temp.path().join("limited.toml");
        let limited_log = temp.path().join("limited.log");
        let config = temp.path().join("normal.toml");
        let log_file = temp.path().join("normal.log");
        write_config_with_frame_limit(&limited_config, &limited_log, 1024);
        write_config(&config, &log_file);

        let limited_provider = MockServer::start(vec![provider_reply(
            "unexpected frame-limit dispatch",
        )])
        .await;
        let provider = MockServer::start(vec![image_provider_reply("image turn reply", 23, 7)]).await;
        append_real_png_provider_config(&limited_config, &limited_provider);
        append_real_png_provider_config(&config, &provider);

        let input = format!(
            "describe the attached real PNG fixture {}",
            "context ".repeat(130)
        );
        let turn_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "turn.submit",
            "params": {
                "session_id": PNG_SESSION_ID,
                "input": &input,
                "images": [{
                    "mime_type": "image/png",
                    "data_base64": TINY_PNG_BASE64
                }]
            }
        }))
        .expect("encode real PNG turn request");
        assert!(
            turn_request.len() > 1024,
            "the shared real PNG turn request must exceed the 1024-byte frame limit: {}",
            turn_request.len()
        );

        // Same bytes first rejected by the daemon's configured frame limit.
        let mut limited = StdioDaemon::spawn(&limited_home, &limited_tmp, Some(&limited_config), &[]).await;
        limited.send_frame(&turn_request).await;
        let oversize = limited.read_frame().await;
        assert_eq!(oversize["id"], Value::Null);
        assert_eq!(oversize["error"]["code"], json!(-32600));
        assert_eq!(oversize["error"]["message"], json!("Invalid Request"));
        let limited_health = limited
            .request(br#"{"jsonrpc":"2.0","id":2,"method":"health","params":{}}"#, 2)
            .await;
        assert_eq!(limited_health["result"]["status"], json!("ok"));
        let limited_sessions = limited
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"session.list","params":{}}"#, 3)
            .await;
        assert_eq!(limited_sessions["result"], json!([]));
        let limited_stdout = limited.terminate("-TERM").await;
        let limited_frames = limited_stdout
            .iter()
            .map(|line| parse_jsonrpc_line(line))
            .collect::<Vec<_>>();
        assert_eq!(
            limited_frames
                .iter()
                .filter(|frame| frame["error"]["code"] == json!(-32600))
                .count(),
            1
        );
        assert_eq!(
            limited_frames
                .iter()
                .filter(|frame| frame["id"] == json!(2))
                .count(),
            1
        );
        assert_eq!(limited_provider.request_count(), 0);
        assert!(
            ws02_session_path(&limited_home, PNG_SESSION_ID).is_none(),
            "a frame-rejected turn must not commit a session"
        );

        // Same bytes accepted by the normal test frame limit.
        let mut daemon = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let accepted = daemon.request(&turn_request, 1).await;
        let operation_id = accepted["result"]["operation_id"]
            .as_str()
            .expect("accepted real PNG turn returns an operation envelope")
            .to_owned();
        let outcome = &accepted["result"]["outcome"]["turn"];
        assert_eq!(outcome["operation_id"].as_str(), Some(operation_id.as_str()));
        assert_eq!(outcome["session_id"].as_str(), Some(PNG_SESSION_ID));
        assert_eq!(outcome["status"].as_str(), Some("completed"));
        assert_eq!(outcome["final_content"].as_str(), Some("image turn reply"));

        let requests = provider.requests();
        assert_eq!(requests.len(), 1, "one accepted turn reaches the provider once");
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].path, "/v1/chat/completions");
        let body = requests[0].json();
        assert_eq!(body["stream"], json!(true));
        let messages = body["messages"].as_array().expect("provider messages array");
        let user_messages = messages
            .iter()
            .filter(|message| message["role"] == json!("user"))
            .collect::<Vec<_>>();
        assert_eq!(
            user_messages.len(),
            1,
            "first real PNG turn sends exactly one image-bearing user message: {body}"
        );
        let blocks = user_messages[0]["content"]
            .as_array()
            .expect("real image user content blocks");
        assert_eq!(
            blocks,
            &vec![
                json!({"type": "text", "text": &input}),
                json!({
                    "type": "image_url",
                    "image_url": {
                        "url": format!("data:image/png;base64,{TINY_PNG_BASE64}")
                    }
                }),
            ]
        );

        let commands = daemon
            .request(br#"{"jsonrpc":"2.0","id":2,"method":"command.list","params":{}}"#, 2)
            .await;
        let specs = commands["result"].as_array().expect("command.list specs");
        let context_spec = specs
            .iter()
            .find(|spec| spec["name"] == json!("/context"))
            .expect("registered /context command");
        assert_eq!(context_spec["summary"], json!("inspect context usage"));
        let compact_spec = specs
            .iter()
            .find(|spec| spec["name"] == json!("/compact"))
            .expect("registered /compact command");
        assert_eq!(compact_spec["summary"], json!("compact session context"));

        let context_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "command.execute",
            "params": {"input": "/context", "session_id": PNG_SESSION_ID}
        }))
        .expect("encode scoped /context read");
        let context = daemon.request(&context_request, 3).await;
        assert!(context["result"].get("operation_id").is_none());
        assert_eq!(context["result"]["is_error"], json!(false));
        let context_text = context["result"]["content"]
            .as_str()
            .expect("/context returns direct plain text");
        assert!(
            context_text.contains("Last accepted request: openai/gpt-4o-mini"),
            "{context_text}"
        );
        assert!(context_text.contains("Input tokens: 23"), "{context_text}");
        assert!(context_text.contains("Output tokens: 7"), "{context_text}");
        assert!(context_text.contains("Used tokens: 30"), "{context_text}");
        assert!(context_text.contains("Context window: 8192"), "{context_text}");
        assert!(context_text.contains("Input budget:"), "{context_text}");

        let unscoped_context = daemon
            .request_any(
                br#"{"jsonrpc":"2.0","id":4,"method":"command.execute","params":{"input":"/context"}}"#,
                4,
            )
            .await;
        assert_eq!(unscoped_context["error"]["code"], json!(-32000));
        assert!(unscoped_context["error"].get("data").is_none());

        let unscoped_compact = daemon
            .request_any(
                br#"{"jsonrpc":"2.0","id":5,"method":"command.execute","params":{"input":"/compact"}}"#,
                5,
            )
            .await;
        assert_eq!(unscoped_compact["error"]["code"], json!(-32000));
        assert!(unscoped_compact["error"]["data"]["operation_id"]
            .as_str()
            .is_some_and(|operation_id| !operation_id.is_empty()));

        let invalid_request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "turn.submit",
            "params": {
                "session_id": PNG_SESSION_ID,
                "input": "mixed valid and invalid image batch",
                "images": [
                    {"mime_type": "image/png", "data_base64": TINY_PNG_BASE64},
                    {"mime_type": "image/png", "data_base64": "bm90IGEgcG5n"}
                ]
            }
        }))
        .expect("encode invalid mixed image batch");
        let rejected = daemon.request_any(&invalid_request, 6).await;
        assert_eq!(rejected["error"]["code"], json!(-32000));
        assert!(rejected["error"]["data"]["operation_id"]
            .as_str()
            .is_some_and(|operation_id| !operation_id.is_empty()));
        assert_eq!(
            provider.request_count(),
            1,
            "an invalid mixed image batch must not dispatch a provider call"
        );

        let after_invalid_context = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "command.execute",
            "params": {"input": "/context", "session_id": PNG_SESSION_ID}
        }))
        .expect("encode post-rejection /context read");
        let after_invalid = daemon.request(&after_invalid_context, 7).await;
        assert_eq!(
            after_invalid["result"]["content"].as_str(),
            Some(context_text),
            "an invalid mixed image batch must not commit context state"
        );

        let normal_stdout = daemon.terminate("-TERM").await;
        assert!(normal_stdout
            .iter()
            .any(|line| parse_jsonrpc_line(line)["id"] == json!(7)));

        let session_data = ws02_session_path(&home, PNG_SESSION_ID)
            .expect("PNG session workspace");
        let agent_history = session_data
            .join("agents")
            .join(format!("{PNG_SESSION_ID}.agent-0.jsonl"));
        let encoded = std::fs::read_to_string(&agent_history)
            .expect("read durable agent JSONL history");
        let stored = encoded
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("parse stored dialog message"))
            .collect::<Vec<_>>();
        assert_eq!(
            stored.len(),
            2,
            "only the accepted real PNG turn commits user and assistant messages"
        );
        assert_eq!(stored[0]["role"], json!("user"));
        assert_eq!(stored[0]["content"], json!(input.as_str()));
        assert_eq!(
            stored[0]["extra"][IMAGE_ATTACHMENTS_KEY]["version"],
            json!(1)
        );
        assert_eq!(
            stored[0]["extra"][IMAGE_ATTACHMENTS_KEY]["images"],
            json!([{"mime_type": "image/png", "data_base64": TINY_PNG_BASE64}])
        );
        assert_eq!(stored[1]["role"], json!("assistant"));
        assert_eq!(stored[1]["content"], json!("image turn reply"));
    }

}
