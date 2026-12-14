use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use runtime_client::{
    ProcessRunOutput, RuntimeClient, RuntimeConfig, RuntimeError, RuntimeProcessInfo,
    RuntimeProcessLog,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

struct MockOpsState {
    expected_token: Option<String>,
    health_mode: Mutex<HealthMode>,
    installed_agents: Mutex<Vec<(String, Value)>>,
    written_files: Mutex<HashMap<String, Vec<u8>>>,
    delete_calls: Mutex<Vec<(String, String)>>,
    run_requests: Mutex<Vec<Value>>,
    start_requests: Mutex<Vec<Value>>,
    log_queries: Mutex<Vec<(String, HashMap<String, String>)>>,
    input_requests: Mutex<Vec<(String, Value)>>,
    kill_calls: Mutex<Vec<String>>,
    logs_payload: Mutex<Value>,
}

#[derive(Clone, Copy)]
enum HealthMode {
    OkJson,
    EmptyOk,
    HtmlOk,
    Redirect,
    DegradedJson,
}

impl MockOpsState {
    fn new(expected_token: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            expected_token: expected_token.map(ToString::to_string),
            health_mode: Mutex::new(HealthMode::OkJson),
            installed_agents: Mutex::new(Vec::new()),
            written_files: Mutex::new(HashMap::new()),
            delete_calls: Mutex::new(Vec::new()),
            run_requests: Mutex::new(Vec::new()),
            start_requests: Mutex::new(Vec::new()),
            log_queries: Mutex::new(Vec::new()),
            input_requests: Mutex::new(Vec::new()),
            kill_calls: Mutex::new(Vec::new()),
            logs_payload: Mutex::new(json!({ "entries": [] })),
        })
    }
}

fn check_auth(headers: &HeaderMap, expected: Option<&str>) -> Result<(), StatusCode> {
    let actual = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    match expected {
        Some(token) => {
            if actual.as_deref() == Some(format!("Bearer {token}").as_str()) {
                Ok(())
            } else {
                Err(StatusCode::UNAUTHORIZED)
            }
        }
        None => {
            if actual.is_none() {
                Ok(())
            } else {
                Err(StatusCode::BAD_REQUEST)
            }
        }
    }
}

async fn handle_health(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
) -> Result<(StatusCode, HeaderMap, String), StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    let mode = *state.health_mode.lock().await;
    let empty_headers = HeaderMap::new();
    match mode {
        HealthMode::OkJson => Ok((
            StatusCode::OK,
            empty_headers,
            json!({ "status": "ok" }).to_string(),
        )),
        HealthMode::EmptyOk => Ok((StatusCode::OK, empty_headers, String::new())),
        HealthMode::HtmlOk => Ok((
            StatusCode::OK,
            empty_headers,
            "<html><body>ok</body></html>".to_string(),
        )),
        HealthMode::Redirect => {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::header::LOCATION,
                axum::http::HeaderValue::from_static("http://127.0.0.1:2468/v1/health"),
            );
            Ok((StatusCode::FOUND, h, String::new()))
        }
        HealthMode::DegradedJson => Ok((
            StatusCode::OK,
            empty_headers,
            json!({ "status": "degraded" }).to_string(),
        )),
    }
}

async fn handle_install_agent(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Path(agent): Path<String>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.installed_agents.lock().await.push((agent, body));
    Ok(StatusCode::OK)
}

async fn handle_write_file(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    let path = query.get("path").cloned().ok_or(StatusCode::BAD_REQUEST)?;
    state.written_files.lock().await.insert(path, body.to_vec());
    Ok(StatusCode::NO_CONTENT)
}

async fn handle_delete_entry(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    let path = query.get("path").cloned().ok_or(StatusCode::BAD_REQUEST)?;
    let recursive = query
        .get("recursive")
        .cloned()
        .ok_or(StatusCode::BAD_REQUEST)?;
    state
        .delete_calls
        .lock()
        .await
        .push((path.clone(), recursive));
    if path == "/err/forbidden" {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    if state.written_files.lock().await.remove(&path).is_some() {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn handle_run_process(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.run_requests.lock().await.push(body.clone());
    let command = body["command"].as_str().unwrap_or_default();
    if command == "slow-cmd" {
        return Ok(Json(json!({
            "exitCode": null,
            "timedOut": true,
            "stdout": "partial",
            "stderr": "timeout"
        })));
    }
    Ok(Json(json!({
        "exitCode": 0,
        "timedOut": false,
        "stdout": "hello stdout\n",
        "stderr": "minor warn\n"
    })))
}

async fn handle_start_process(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.start_requests.lock().await.push(body);
    Ok(Json(json!({
        "id": "proc-42",
        "status": "running",
        "exitCode": null
    })))
}

async fn handle_get_process(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    let payload = if id == "proc-done" {
        json!({ "id": id, "status": "exited", "exitCode": 0 })
    } else {
        json!({ "id": id, "status": "running", "exitCode": null })
    };
    Ok(Json(payload))
}

async fn handle_get_logs(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.log_queries.lock().await.push((id, query));
    Ok(Json(state.logs_payload.lock().await.clone()))
}

async fn handle_send_input(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.input_requests.lock().await.push((id, body));
    Ok(StatusCode::NO_CONTENT)
}

async fn handle_kill_process(
    State(state): State<Arc<MockOpsState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, state.expected_token.as_deref())?;
    state.kill_calls.lock().await.push(id.clone());
    match id.as_str() {
        "proc-missing" => Err(StatusCode::NOT_FOUND),
        "proc-error" => Err(StatusCode::INTERNAL_SERVER_ERROR),
        _ => Ok(StatusCode::NO_CONTENT),
    }
}

async fn spawn_ops_server(state: Arc<MockOpsState>) -> Result<String, std::io::Error> {
    let app = Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/agents/{agent}/install", post(handle_install_agent))
        .route("/v1/fs/file", put(handle_write_file))
        .route("/v1/fs/entry", delete(handle_delete_entry))
        .route("/v1/processes/run", post(handle_run_process))
        .route("/v1/processes", post(handle_start_process))
        .route("/v1/processes/{id}", get(handle_get_process))
        .route("/v1/processes/{id}/logs", get(handle_get_logs))
        .route("/v1/processes/{id}/input", post(handle_send_input))
        .route("/v1/processes/{id}/kill", post(handle_kill_process))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(format!("http://{addr}"))
}

#[tokio::test]
async fn health_install_and_fs_primitives_roundtrip() {
    let state = MockOpsState::new(Some("ops-secret"));
    let base_url = spawn_ops_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("ops-secret".to_string()),
    })
    .unwrap();

    client.health().await.unwrap();
    *state.health_mode.lock().await = HealthMode::EmptyOk;
    assert!(matches!(
        client.health().await,
        Err(RuntimeError::Protocol(_))
    ));
    *state.health_mode.lock().await = HealthMode::HtmlOk;
    assert!(matches!(
        client.health().await,
        Err(RuntimeError::Protocol(_))
    ));
    *state.health_mode.lock().await = HealthMode::Redirect;
    assert!(matches!(
        client.health().await,
        Err(RuntimeError::HttpStatus { status: 302, .. })
    ));
    *state.health_mode.lock().await = HealthMode::DegradedJson;
    assert!(matches!(
        client.health().await,
        Err(RuntimeError::Protocol(_))
    ));

    client.install_agent("claude").await.unwrap();
    assert_eq!(
        state.installed_agents.lock().await.as_slice(),
        &[("claude".to_string(), json!({}))]
    );

    let path = "/root/.claude/dir with space/creds&v=1.json";
    let raw_bytes = b"{\"token\":\"abc\"}\n";
    client.write_file(path, raw_bytes).await.unwrap();
    assert_eq!(
        state
            .written_files
            .lock()
            .await
            .get(path)
            .map(Vec::as_slice),
        Some(raw_bytes.as_slice())
    );

    client.delete_entry(path, false).await.unwrap();
    client.delete_entry(path, true).await.unwrap();
    let err = client
        .delete_entry("/err/forbidden", false)
        .await
        .unwrap_err();
    assert!(matches!(err, RuntimeError::HttpStatus { status: 500, .. }));
    assert_eq!(
        state.delete_calls.lock().await.as_slice(),
        &[
            (path.to_string(), "false".to_string()),
            (path.to_string(), "true".to_string()),
            ("/err/forbidden".to_string(), "false".to_string()),
        ]
    );
}

#[tokio::test]
async fn run_process_handles_normal_and_timeout_outputs() {
    let state = MockOpsState::new(Some("proc-token"));
    let base_url = spawn_ops_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("proc-token".to_string()),
    })
    .unwrap();

    let out = client
        .run_process("echo", &["hi", "there"], Some(5000))
        .await
        .unwrap();
    assert_eq!(
        out,
        ProcessRunOutput {
            exit_code: 0,
            timed_out: false,
            stdout: "hello stdout\n".to_string(),
            stderr: "minor warn\n".to_string(),
        }
    );

    let timed_out = client.run_process("slow-cmd", &[], None).await.unwrap();
    assert_eq!(timed_out.exit_code, -1);
    assert!(timed_out.timed_out);
    let run_reqs = state.run_requests.lock().await.clone();
    assert_eq!(
        run_reqs[0],
        json!({ "command": "echo", "args": ["hi", "there"], "timeoutMs": 5000 })
    );
    assert_eq!(run_reqs[1], json!({ "command": "slow-cmd", "args": [] }));
}

#[tokio::test]
async fn interactive_process_lifecycle_roundtrip() {
    let state = MockOpsState::new(Some("proc-token"));
    let base_url = spawn_ops_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("proc-token".to_string()),
    })
    .unwrap();

    let started = client
        .start_process("codex", &["login", "--device-auth"], true, true)
        .await
        .unwrap();
    assert_eq!(
        started,
        RuntimeProcessInfo {
            id: "proc-42".to_string(),
            status: "running".to_string(),
            exit_code: None,
        }
    );
    assert_eq!(
        state.start_requests.lock().await.as_slice(),
        &[json!({
            "command": "codex",
            "args": ["login", "--device-auth"],
            "tty": true,
            "interactive": true
        })]
    );

    let finished = client.get_process("proc-done").await.unwrap();
    assert_eq!(finished.status, "exited");
    assert_eq!(finished.exit_code, Some(0));

    client.send_process_input("proc-42", "yes\n").await.unwrap();
    assert_eq!(
        state.input_requests.lock().await.as_slice(),
        &[(
            "proc-42".to_string(),
            json!({ "data": "yes\n", "encoding": "utf8" })
        )]
    );

    client.kill_process("proc-42").await.unwrap();
    client.kill_process("proc-missing").await.unwrap();
    let kill_err = client.kill_process("proc-error").await.unwrap_err();
    assert!(matches!(
        kill_err,
        RuntimeError::HttpStatus { status: 500, .. }
    ));
}

#[tokio::test]
async fn get_process_logs_decodes_utf8_and_base64_entries() {
    let state = MockOpsState::new(Some("log-token"));
    let lossy_b64 = STANDARD.encode([b'o', b'k', b' ', 0xFF, b'!']);
    let utf8_b64 = STANDARD.encode("登录链接: https://example.com\n");
    *state.logs_payload.lock().await = json!({
        "entries": [
            { "sequence": 1, "stream": "stdout", "data": "plain line\n", "encoding": "utf8" },
            { "sequence": 2, "stream": "stdout", "data": utf8_b64, "encoding": "base64" },
            { "sequence": 3, "stream": "stderr", "data": lossy_b64, "encoding": "base64" },
            { "sequence": 4, "stream": "stdout", "data": "default utf8" }
        ]
    });

    let base_url = spawn_ops_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("log-token".to_string()),
    })
    .unwrap();

    let logs = client
        .get_process_logs("proc-42", "combined", Some(1))
        .await
        .unwrap();
    assert_eq!(logs, expected_decoded_logs());

    client
        .get_process_logs("proc-42", "stdout", None)
        .await
        .unwrap();
    let queries = state.log_queries.lock().await.clone();
    assert_eq!(queries[0].0, "proc-42");
    assert_eq!(
        queries[0].1.get("stream").map(String::as_str),
        Some("combined")
    );
    assert_eq!(queries[0].1.get("since").map(String::as_str), Some("1"));
    assert_eq!(
        queries[1].1.get("stream").map(String::as_str),
        Some("stdout")
    );
    assert!(!queries[1].1.contains_key("since"));

    *state.logs_payload.lock().await = json!({
        "entries": [{ "sequence": 9, "stream": "stdout", "data": "!!!not-base64!!!", "encoding": "base64" }]
    });
    assert!(matches!(
        client.get_process_logs("proc-42", "combined", None).await,
        Err(RuntimeError::Decode(_))
    ));
}

fn expected_decoded_logs() -> Vec<RuntimeProcessLog> {
    vec![
        RuntimeProcessLog {
            sequence: 1,
            stream: "stdout".to_string(),
            text: "plain line\n".to_string(),
        },
        RuntimeProcessLog {
            sequence: 2,
            stream: "stdout".to_string(),
            text: "登录链接: https://example.com\n".to_string(),
        },
        RuntimeProcessLog {
            sequence: 3,
            stream: "stderr".to_string(),
            text: "ok \u{FFFD}!".to_string(),
        },
        RuntimeProcessLog {
            sequence: 4,
            stream: "stdout".to_string(),
            text: "default utf8".to_string(),
        },
    ]
}

#[tokio::test]
async fn ops_respects_bearer_auth_and_optional_token() {
    let authed_state = MockOpsState::new(Some("expected"));
    let authed_url = spawn_ops_server(Arc::clone(&authed_state)).await.unwrap();
    let wrong_client = RuntimeClient::new(RuntimeConfig {
        base_url: authed_url,
        token: Some("wrong".to_string()),
    })
    .unwrap();
    assert!(matches!(
        wrong_client.install_agent("codex").await,
        Err(RuntimeError::HttpStatus { status: 401, .. })
    ));
    assert!(matches!(
        wrong_client.write_file("/tmp/a", b"x").await,
        Err(RuntimeError::HttpStatus { status: 401, .. })
    ));
    assert!(matches!(
        wrong_client.delete_entry("/tmp/a", false).await,
        Err(RuntimeError::HttpStatus { status: 401, .. })
    ));
    assert!(matches!(
        wrong_client.run_process("ls", &[], None).await,
        Err(RuntimeError::HttpStatus { status: 401, .. })
    ));
    assert!(matches!(
        wrong_client.kill_process("proc-1").await,
        Err(RuntimeError::HttpStatus { status: 401, .. })
    ));

    let unauthed_state = MockOpsState::new(None);
    let unauthed_url = spawn_ops_server(Arc::clone(&unauthed_state)).await.unwrap();
    let open_client = RuntimeClient::new(RuntimeConfig {
        base_url: unauthed_url,
        token: None,
    })
    .unwrap();
    open_client.health().await.unwrap();
    open_client.install_agent("opencode").await.unwrap();
}
