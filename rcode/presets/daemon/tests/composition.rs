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

        async fn request(&mut self, request: &[u8], expected_id: u64) -> Value {
            self.stdin.write_all(request).await.expect("write JSON-RPC request");
            self.stdin.write_all(b"\n").await.expect("terminate JSON-RPC request");
            self.stdin.flush().await.expect("flush JSON-RPC request");

            loop {
                let line = tokio::time::timeout(RESPONSE_TIMEOUT, self.stdout.next_line())
                    .await
                    .expect("timed out waiting for JSON-RPC response")
                    .expect("read daemon stdout")
                    .expect("daemon closed stdout before responding");
                let frame = parse_jsonrpc_line(&line);
                self.stdout_lines.push(line);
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
        response["result"]["session_id"]
            .as_str()
            .expect("session.create response includes session_id")
            .to_owned()
    }

    async fn submit_turn(
        daemon: &mut StdioDaemon,
        id: u64,
        session_id: &str,
        input: &str,
        expected_reply: &str,
    ) -> String {
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": id, "method": "turn.submit",
            "params": {"session_id": session_id, "input": input}
        }))
        .expect("encode turn.submit request");
        let response = daemon.request(&request, id).await;
        assert_eq!(response["result"]["session_id"].as_str(), Some(session_id), "{response}");
        assert_eq!(response["result"]["status"].as_str(), Some("completed"), "{response}");
        assert_eq!(response["result"]["final_content"].as_str(), Some(expected_reply), "{response}");
        response["result"]["turn_id"]
            .as_str()
            .expect("turn.submit response includes turn_id")
            .to_owned()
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
        let listed = first
            .request(br#"{"jsonrpc":"2.0","id":4,"method":"session.list","params":{}}"#, 4)
            .await;
        assert_sessions(&listed, &[&first_id, &second_id]);

        let first_turn = submit_turn(&mut first, 5, &first_id, "first prompt", "first reply").await;
        let second_turn = submit_turn(&mut first, 6, &second_id, "second prompt", "second reply").await;
        assert_ne!(first_turn, second_turn);

        // Explicitly repeating the default must not change the effective configuration.
        append_config(&config, "\n[session_store]\nfsync_on_append = true\n");
        let reload = first
            .request(br#"{"jsonrpc":"2.0","id":7,"method":"config.reload","params":{}}"#, 7)
            .await;
        assert_eq!(reload["result"]["status"].as_str(), Some("Unchanged"), "{reload}");

        let first_stdout = first.terminate("-TERM").await;
        assert_response_ids(&first_stdout, &[1, 2, 3, 4, 5, 6, 7]);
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
}
