#[cfg(unix)]
#[path = "../../../extensions/llm_providers/tests/common/mod.rs"]
mod provider_test_support;

#[cfg(unix)]
mod unix {
    use super::provider_test_support::{MockServer, Reply};
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
    use tokio::process::{Child, ChildStdin, ChildStdout, Command};

    const RESPONSE_TIMEOUT: Duration = Duration::from_secs(20);
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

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

        async fn request(&mut self, request: &[u8], expected_id: u64) -> Value {
            self.stdin.write_all(request).await.expect("write JSON-RPC request");
            self.stdin.write_all(b"\n").await.expect("terminate JSON-RPC request");
            self.stdin.flush().await.expect("flush JSON-RPC request");

            loop {
                let frame = self.read_frame().await;
                if frame.get("id").and_then(Value::as_u64) == Some(expected_id) {
                    assert!(frame.get("error").is_none(), "JSON-RPC error response: {frame}");
                    assert!(frame.get("result").is_some(), "missing JSON-RPC result: {frame}");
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
                assert_eq!(
                    frame["method"].as_str(),
                    Some("activity.completed"),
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

    fn write_config(path: &Path, log_file: &Path) {
        let log_file = serde_json::to_string(&log_file.to_string_lossy())
            .expect("serialize log file path for TOML");
        std::fs::write(
            path,
            format!(
                concat!(
                    "[frontend.daemon]\n",
                    "transport = {{ type = \"stdio_ndjson\" }}\n",
                    "max_connections = 64\n",
                    "max_frame_bytes = 1048576\n",
                    "max_requests_per_second = 20\n",
                    "max_request_burst = 40\n",
                    "schedules = []\n",
                    "[config_loader]\n",
                    "watch_enabled = false\n",
                    "\n",
                    "\n",
                    "[observability]\n",
                    "log_file = {}\n"
                ),
                log_file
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
        response["result"]["outcome"]["session_id"]
            .as_str()
            .expect("session.create outcome includes session_id")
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
        let outcome = &response["result"]["outcome"];
        assert_eq!(outcome["operation_id"].as_str(), Some(operation_id.as_str()), "{response}");
        assert_eq!(outcome["session_id"].as_str(), Some(session_id), "{response}");
        assert_eq!(outcome["status"].as_str(), Some("completed"), "{response}");
        assert_eq!(outcome["final_content"].as_str(), Some(expected_reply), "{response}");
        let turn_id = outcome["turn_id"]
            .as_str()
            .expect("turn.submit outcome includes turn_id")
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

    fn generation_path(home: &Path, generation: &str) -> PathBuf {
        home.join(".rcode")
            .join("local")
            .join("checkpoints")
            .join("daemon")
            .join("generations")
            .join(generation)
    }

    #[tokio::test]
    async fn stdio_daemon_serves_jsonrpc_and_commits_restorable_generations() {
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
        let generation_one = generation_path(&home, "00000000000000000001");
        assert!(generation_one.is_dir(), "first clean shutdown must commit generation 1");

        let mut second = StdioDaemon::spawn(&home, &tmpdir, Some(&config), &[]).await;
        let health = second
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let listed = second
            .request(br#"{"jsonrpc":"2.0","id":2,"method":"session.list","params":{}}"#, 2)
            .await;
        assert_sessions(&listed, &[&first_id, &second_id]);
        submit_turn(
            &mut second,
            3,
            &first_id,
            "first continuation",
            "first continuation reply",
        )
        .await;
        submit_turn(
            &mut second,
            4,
            &second_id,
            "second continuation",
            "second continuation reply",
        )
        .await;
        assert_no_notifications(&second.stdout_lines);

        let second_stdout = second.terminate("-INT").await;
        assert_response_ids(&second_stdout, &[1, 2, 3, 4]);
        let generation_two = generation_path(&home, "00000000000000000002");
        assert!(generation_two.is_dir(), "SIGINT shutdown must commit generation 2");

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
    async fn no_toml_uses_preset_store_defaults_and_excludes_the_same_namespace() {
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
        let meta_path = home
            .join(".rcode")
            .join("local")
            .join("sessions")
            .join(&session_id)
            .join("data")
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
        assert_eq!(reload["result"]["status"].as_str(), Some("Unchanged"), "{reload}");

        let contender = daemon_command(&home, &tmpdir, None, &[])
            .spawn()
            .expect("spawn competing daemon");
        let output = tokio::time::timeout(RESPONSE_TIMEOUT, contender.wait_with_output())
            .await
            .expect("competing daemon did not fail within the timeout")
            .expect("wait for competing daemon");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "second daemon unexpectedly acquired the namespace");
        assert!(
            stderr.contains("checkpoint namespace is already locked"),
            "second daemon did not report namespace contention: {stderr}"
        );
        assert!(output.stdout.is_empty(), "failed startup must not admit JSON-RPC requests");

        let mut independent = StdioDaemon::spawn(&other_home, &other_tmpdir, None, &[]).await;
        let health = independent
            .request(br#"{"jsonrpc":"2.0","id":1,"method":"health","params":{}}"#, 1)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let independent_stdout = independent.terminate("-TERM").await;
        assert_response_ids(&independent_stdout, &[1]);
        assert!(generation_path(&other_home, "00000000000000000001").is_dir());

        let health = first
            .request(br#"{"jsonrpc":"2.0","id":4,"method":"health","params":{}}"#, 4)
            .await;
        assert_eq!(health["result"]["status"].as_str(), Some("ok"));
        let first_stdout = first.terminate("-TERM").await;
        assert_response_ids(&first_stdout, &[1, 2, 3, 4]);
        assert!(generation_path(&home, "00000000000000000001").is_dir());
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
        assert!(!home.join(".rcode").join("local").join("sessions").exists());

        write_memory_store_config(&config, &log_file, &data_dir, true);
        let reload = memory
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#, 3)
            .await;
        assert_eq!(reload["result"]["status"].as_str(), Some("Applied"), "{reload}");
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
        assert!(!other_home.join(".rcode").join("local").join("sessions").exists());

        write_memory_store_config(&config, &log_file, &data_dir, true);
        let reload = jsonl
            .request(br#"{"jsonrpc":"2.0","id":3,"method":"config.reload","params":{}}"#, 3)
            .await;
        assert_eq!(reload["result"]["status"].as_str(), Some("Unchanged"), "{reload}");
        let jsonl_stdout = jsonl.terminate("-TERM").await;
        assert_response_ids(&jsonl_stdout, &[1, 2, 3]);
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
        let session_id = created["result"]["outcome"]["session_id"]
            .as_str()
            .expect("session.create operation result includes session_id")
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

        let global_model_input = "/model \"anthropic/claude-sonnet-4\"";
        let model_input =
            "/model \"openai/gpt-4.1:high\" \"anthropic/claude-sonnet-4\" openai/o3";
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
            Some("anthropic/claude-sonnet-4,openai/o3")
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
        assert!(specs.iter().any(|spec| spec["name"] == json!("/config")));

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
        assert!(!preview_content.contains("frontend.daemon.max_requests_per_second"));
        assert!(!preview_content.contains("21"));

        let confirm = daemon
            .request(
                br#"{"jsonrpc":"2.0","id":8,"method":"command.execute","params":{"input":"/config save confirm"}}"#,
                8,
            )
            .await;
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
    }

}
