use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::Stream;
use runtime_client::{
    AgentInfo, McpHeader, McpHttpServer, OpenSessionRequest, RuntimeClient, RuntimeConfig,
    RuntimeError, RuntimeEvent, RuntimeModeOption, RuntimeModelOption, RuntimePermissionOption,
    SessionMeta,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Mutex};

#[derive(Clone, Copy, PartialEq, Eq)]
enum SseMode {
    Normal,
    DropOnceThenKeep,
    DropThen404,
    FailInitial,
}

#[derive(Clone, Copy, Default)]
struct MockBehavior {
    omit_system_prompt_cap: bool,
    reject_system_prompt: bool,
    reject_config_rpcs: bool,
    legacy_set_model_only: bool,
    config_rpc_error_code: Option<i64>,
    include_session_meta: bool,
    model_config_id: Option<&'static str>,
    hang_prompt_post: bool,
}

struct MockState {
    expected_token: String,
    sse_tx: Mutex<Option<mpsc::UnboundedSender<Event>>>,
    received_posts: Mutex<Vec<Value>>,
    received_deletes: Mutex<Vec<String>>,
    received_agents: Mutex<Vec<String>>,
    last_event_ids: Mutex<Vec<Option<String>>>,
    sse_connect_count: Mutex<u32>,
    sse_mode: SseMode,
    behavior: MockBehavior,
}

impl MockState {
    fn new(expected_token: &str, sse_mode: SseMode) -> Arc<Self> {
        Self::with_behavior(expected_token, sse_mode, MockBehavior::default())
    }

    fn with_behavior(expected_token: &str, sse_mode: SseMode, behavior: MockBehavior) -> Arc<Self> {
        Arc::new(Self {
            expected_token: expected_token.to_string(),
            sse_tx: Mutex::new(None),
            received_posts: Mutex::new(Vec::new()),
            received_deletes: Mutex::new(Vec::new()),
            received_agents: Mutex::new(Vec::new()),
            last_event_ids: Mutex::new(Vec::new()),
            sse_connect_count: Mutex::new(0),
            sse_mode,
            behavior,
        })
    }

    async fn push_sse(&self, id: &str, payload: Value) {
        if let Some(tx) = self.sse_tx.lock().await.as_ref() {
            let _ = tx.send(Event::default().id(id).data(payload.to_string()));
        }
    }
}

fn check_auth(headers: &HeaderMap, expected: &str) -> Result<(), StatusCode> {
    let expected_header = format!("Bearer {expected}");
    let actual = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if actual != expected_header {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(())
}

async fn handle_health(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, &state.expected_token)?;
    Ok(Json(json!({ "status": "ok" })))
}

async fn handle_agents(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    check_auth(&headers, &state.expected_token)?;
    Ok(Json(json!({
        "agents": [
            {
                "id": "codex",
                "installed": true,
                "credentialsAvailable": true
            }
        ]
    })))
}

async fn handle_acp_sse(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, StatusCode> {
    check_auth(&headers, &state.expected_token)?;
    let last_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    state.last_event_ids.lock().await.push(last_id);

    let mut count = state.sse_connect_count.lock().await;
    *count += 1;
    let current_connect = *count;
    drop(count);

    if state.sse_mode == SseMode::FailInitial {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    if state.sse_mode == SseMode::DropThen404 && current_connect > 1 {
        return Err(StatusCode::NOT_FOUND);
    }

    let (tx, rx) = mpsc::unbounded_channel::<Event>();
    if matches!(
        state.sse_mode,
        SseMode::DropOnceThenKeep | SseMode::DropThen404
    ) && current_connect == 1
    {
        let _ = tx.send(
            Event::default().id("evt-drop-1").data(
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "before-drop" }
                        }
                    }
                })
                .to_string(),
            ),
        );
        drop(tx);
    } else {
        *state.sse_tx.lock().await = Some(tx);
    }

    let stream = async_stream_from_rx(rx);
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

fn async_stream_from_rx(
    rx: mpsc::UnboundedReceiver<Event>,
) -> impl Stream<Item = Result<Event, Infallible>> {
    futures_util::stream::unfold(rx, |mut rx| async move {
        let event = rx.recv().await?;
        Some((Ok(event), rx))
    })
}

async fn handle_acp_post(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    Json(body): Json<Value>,
) -> Result<axum::response::Response, StatusCode> {
    check_auth(&headers, &state.expected_token)?;
    if let Some(agent) = query.get("agent") {
        state.received_agents.lock().await.push(agent.clone());
    }
    state.received_posts.lock().await.push(body.clone());

    let method = body
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let id = body.get("id").cloned();

    match method {
        "initialize" => {
            let result = if state.behavior.omit_system_prompt_cap {
                json!({ "protocolVersion": 1 })
            } else {
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {
                        "sessionCapabilities": {
                            "systemPrompt": { "append": true }
                        }
                    }
                })
            };
            Ok(Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            }))
            .into_response())
        }
        "session/new" => Ok(handle_session_new(&state, &body, id).await),
        "session/set_mode" | "session/set_config_option" | "session/set_model" => {
            Ok(handle_config_rpc(&state, method, id))
        }
        "session/prompt" => {
            spawn_prompt_events(Arc::clone(&state), id);
            if state.behavior.hang_prompt_post {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            Ok(StatusCode::ACCEPTED.into_response())
        }
        _ => Ok(StatusCode::ACCEPTED.into_response()),
    }
}

async fn handle_session_new(
    state: &MockState,
    body: &Value,
    id: Option<Value>,
) -> axum::response::Response {
    if state.behavior.reject_system_prompt && body["params"].get("systemPrompt").is_some() {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32602,
                "message": "unknown field systemPrompt"
            }
        }))
        .into_response();
    }
    let result = if state.behavior.include_session_meta {
        session_new_meta_fixture(state.behavior.model_config_id.unwrap_or("model"))
    } else {
        json!({ "sessionId": "sess-123" })
    };
    if let Some(req_id) = id.clone() {
        state
            .push_sse(
                "dup-new",
                json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": result,
                }),
            )
            .await;
    }
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    }))
    .into_response()
}

fn handle_config_rpc(
    state: &MockState,
    method: &str,
    id: Option<Value>,
) -> axum::response::Response {
    if state.behavior.legacy_set_model_only && method == "session/set_config_option" {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32601,
                "message": "method not found"
            }
        }))
        .into_response();
    }
    if state.behavior.reject_config_rpcs || state.behavior.config_rpc_error_code.is_some() {
        let code = state.behavior.config_rpc_error_code.unwrap_or(-32601);
        return Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": "rpc config rejected"
            }
        }))
        .into_response();
    }
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {}
    }))
    .into_response()
}

fn session_new_meta_fixture(model_config_id: &str) -> Value {
    json!({
        "sessionId": "sess-123",
        "configOptions": [
            {
                "id": model_config_id,
                "category": "model",
                "currentValue": "gpt-5.4",
                "options": [
                    { "value": "gpt-5.4", "name": "GPT-5.4", "description": "Default flagship" },
                    { "value": "gpt-5.4-mini", "name": "GPT-5.4 Mini", "description": "Fast model" }
                ]
            }
        ],
        "modes": {
            "currentModeId": "read-only",
            "availableModes": [
                { "id": "read-only", "name": "Read Only", "description": "Ask before edits" },
                { "id": "agent-full-access", "name": "Full Access", "description": "Run without prompts" }
            ]
        }
    })
}

fn prompt_fixture_events(id: Option<Value>) -> Vec<(&'static str, Value)> {
    vec![
        (
            "e-1",
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": { "update": { "sessionUpdate": "agent_thought_chunk", "content": { "type": "text", "text": "分析中" } } }
            }),
        ),
        (
            "e-2",
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": { "update": { "sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "读取文件", "kind": "read", "status": "in_progress", "rawInput": { "path": "Cargo.toml" } } }
            }),
        ),
        (
            "e-3",
            json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "session/request_permission",
                "params": { "toolCall": { "title": "执行命令", "kind": "execute", "rawInput": "cargo test" }, "options": [{ "optionId": "allow_once", "name": "允许一次", "kind": "allow_once" }] }
            }),
        ),
        (
            "e-4",
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": { "update": { "sessionUpdate": "tool_call_update", "toolCallId": "call-1", "status": "completed", "rawOutput": { "ok": true } } }
            }),
        ),
        (
            "e-5",
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": { "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "已完成修改" } } }
            }),
        ),
        (
            "e-6",
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": { "update": { "sessionUpdate": "session_info_update", "title": "测试会话标题" } }
            }),
        ),
        (
            "e-7",
            json!({ "jsonrpc": "2.0", "id": id, "result": { "stopReason": "end_turn" } }),
        ),
    ]
}

fn spawn_prompt_events(state: Arc<MockState>, id: Option<Value>) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        for (event_id, payload) in prompt_fixture_events(id) {
            state.push_sse(event_id, payload).await;
        }
    });
}

async fn handle_acp_delete(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    Path(server_id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    check_auth(&headers, &state.expected_token)?;
    state.received_deletes.lock().await.push(server_id);
    Ok(StatusCode::NO_CONTENT)
}

async fn spawn_mock_server(state: Arc<MockState>) -> Result<String, std::io::Error> {
    let app = Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/agents", get(handle_agents))
        .route(
            "/v1/acp/{server_id}",
            post(handle_acp_post)
                .get(handle_acp_sse)
                .delete(handle_acp_delete),
        )
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(format!("http://{addr}"))
}

#[tokio::test]
async fn full_acp_roundtrip_over_http_and_sse() {
    let state = MockState::new("secret-token", SseMode::Normal);
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("secret-token".to_string()),
    })
    .unwrap();

    client.health().await.unwrap();
    let agents = client.list_agents().await.unwrap();
    assert_eq!(
        agents,
        vec![AgentInfo {
            id: "codex".to_string(),
            installed: true,
            credentials_available: true,
        }]
    );

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: vec![McpHttpServer {
                name: "local".to_string(),
                url: "http://127.0.0.1:8080/mcp".to_string(),
                headers: vec![McpHeader {
                    name: "X-Key".to_string(),
                    value: "v1".to_string(),
                }],
            }],
            system_prompt: None,
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(session.session_id(), "sess-123");

    let mut rx = session.subscribe();
    let stop_reason = session.prompt("请帮我检查").await.unwrap();
    assert_eq!(stop_reason, "end_turn");

    let mut events = Vec::new();
    for _ in 0..7 {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        events.push(ev);
    }

    assert_expected_events(&events);

    session
        .respond_permission(json!(99), Some("allow_once"))
        .await
        .unwrap();
    session.respond_permission(json!(100), None).await.unwrap();
    session.cancel().await.unwrap();
    assert!(!session.is_closed());
    session.close().await.unwrap();
    assert!(session.is_closed());

    assert!(verify_recorded_requests(&state).await.is_ok());
}

fn assert_expected_events(events: &[RuntimeEvent]) {
    assert_eq!(
        events[0],
        RuntimeEvent::ThoughtDelta {
            text: "分析中".to_string()
        }
    );
    assert_eq!(
        events[1],
        RuntimeEvent::ToolCall {
            tool_call_id: "call-1".to_string(),
            title: "读取文件".to_string(),
            kind: "read".to_string(),
            status: "in_progress".to_string(),
            raw_input: Some(json!({ "path": "Cargo.toml" })),
        }
    );
    assert_eq!(
        events[2],
        RuntimeEvent::PermissionRequested {
            request_id: json!(99),
            title: "执行命令".to_string(),
            detail: "cargo test".to_string(),
            options: vec![RuntimePermissionOption {
                option_id: "allow_once".to_string(),
                label: "允许一次".to_string(),
                kind: "allow_once".to_string(),
            }],
        }
    );
    assert_eq!(
        events[3],
        RuntimeEvent::ToolCallUpdate {
            tool_call_id: "call-1".to_string(),
            title: None,
            status: Some("completed".to_string()),
            raw_output: Some(json!({ "ok": true })),
        }
    );
    assert_eq!(
        events[4],
        RuntimeEvent::TextDelta {
            text: "已完成修改".to_string()
        }
    );
    assert_eq!(
        events[5],
        RuntimeEvent::TitleUpdated {
            title: "测试会话标题".to_string()
        }
    );
    assert_eq!(
        events[6],
        RuntimeEvent::TurnCompleted {
            stop_reason: "end_turn".to_string()
        }
    );
}

async fn verify_recorded_requests(state: &MockState) -> Result<(), &'static str> {
    let agents = state.received_agents.lock().await;
    assert_eq!(agents.as_slice(), &["codex"]);

    let posts = state.received_posts.lock().await;
    let new_req = posts
        .iter()
        .find(|p| p.get("method").and_then(Value::as_str) == Some("session/new"))
        .ok_or("missing session/new")?;
    assert_eq!(new_req["params"]["mcpServers"][0]["type"], "http");
    assert_eq!(
        new_req["params"]["mcpServers"][0]["headers"][0]["name"],
        "X-Key"
    );

    let cancel_req = posts
        .iter()
        .find(|p| p.get("method").and_then(Value::as_str) == Some("session/cancel"))
        .ok_or("missing session/cancel")?;
    assert!(cancel_req.get("id").is_none());
    assert_eq!(cancel_req["params"]["sessionId"], "sess-123");

    let perm_selected = posts
        .iter()
        .find(|p| p.get("id") == Some(&json!(99)))
        .ok_or("missing selected permission response")?;
    assert_eq!(perm_selected["result"]["outcome"]["outcome"], "selected");
    assert_eq!(perm_selected["result"]["outcome"]["optionId"], "allow_once");

    let perm_cancelled = posts
        .iter()
        .find(|p| p.get("id") == Some(&json!(100)))
        .ok_or("missing cancelled permission response")?;
    assert_eq!(perm_cancelled["result"]["outcome"]["outcome"], "cancelled");

    let deletes = state.received_deletes.lock().await;
    assert_eq!(deletes.len(), 1);
    Ok(())
}

#[tokio::test]
async fn sse_reconnects_with_last_event_id() {
    let state = MockState::new("tok", SseMode::DropOnceThenKeep);
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if state.last_event_ids.lock().await.len() >= 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let ids = state.last_event_ids.lock().await.clone();
    assert_eq!(ids[0], None);
    assert_eq!(ids[1].as_deref(), Some("evt-drop-1"));

    assert!(!session.is_closed());
    session.close().await.unwrap();
    assert!(session.is_closed());
}

#[tokio::test]
async fn validates_config_and_reports_chinese_errors() {
    let invalid = RuntimeClient::new(RuntimeConfig {
        base_url: "ftp://invalid".to_string(),
        token: None,
    });
    assert!(invalid.unwrap_err().to_string().contains("运行时配置无效"));

    let state = MockState::new("expected-secret", SseMode::Normal);
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("wrong-secret".to_string()),
    })
    .unwrap();
    let err = client.health().await.unwrap_err();
    assert!(err.to_string().contains("401"));
    assert!(err.to_string().contains("异常状态码"));
}

#[tokio::test]
async fn sse_termination_marks_closed_and_fails_rpc_fast() {
    let state = MockState::new("tok", SseMode::DropThen404);
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !session.is_closed() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let prompt_result = tokio::time::timeout(Duration::from_secs(1), session.prompt("hello"))
        .await
        .expect("rpc_call should fail immediately after SSE closes");
    assert!(matches!(prompt_result, Err(RuntimeError::StreamClosed)));
    assert!(prompt_result.unwrap_err().to_string().contains("已关闭"));
}

#[tokio::test]
async fn bootstrap_deletes_acp_when_sse_connect_fails() {
    let state = MockState::new("tok", SseMode::FailInitial);
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let err = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .err()
        .expect("open_session should fail when SSE connect returns 500");
    assert!(matches!(err, RuntimeError::HttpStatus { status: 500, .. }));
    assert_eq!(state.received_deletes.lock().await.len(), 1);
}

#[tokio::test]
async fn session_new_sends_system_prompt_parses_meta_and_configures_mode_and_model() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            include_session_meta: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: Some("你是 AquaBot 助手".to_string()),
            mode: Some("agent-full-access".to_string()),
            model: Some("gpt-5.4-mini".to_string()),
            effort: None,
        })
        .await
        .unwrap();

    assert_expected_session_meta(session.meta());

    session.set_mode("read-only").await.unwrap();
    session.set_model("gpt-5.4").await.unwrap();
    session.close().await.unwrap();

    assert!(assert_session_config_requests(&state).await.is_ok());
}

fn assert_expected_session_meta(meta: &SessionMeta) {
    assert_eq!(meta.current_mode.as_deref(), Some("agent-full-access"));
    assert_eq!(meta.current_model.as_deref(), Some("gpt-5.4-mini"));
    assert_eq!(
        meta.models,
        vec![
            RuntimeModelOption {
                id: "gpt-5.4".to_string(),
                name: "GPT-5.4".to_string(),
                description: Some("Default flagship".to_string()),
            },
            RuntimeModelOption {
                id: "gpt-5.4-mini".to_string(),
                name: "GPT-5.4 Mini".to_string(),
                description: Some("Fast model".to_string()),
            },
        ]
    );
    assert_eq!(
        meta.modes,
        vec![
            RuntimeModeOption {
                id: "read-only".to_string(),
                name: "Read Only".to_string(),
                description: Some("Ask before edits".to_string()),
            },
            RuntimeModeOption {
                id: "agent-full-access".to_string(),
                name: "Full Access".to_string(),
                description: Some("Run without prompts".to_string()),
            },
        ]
    );
}

async fn assert_session_config_requests(state: &MockState) -> Result<(), &'static str> {
    let posts = state.received_posts.lock().await;
    let new_req = posts
        .iter()
        .find(|p| p.get("method").and_then(Value::as_str) == Some("session/new"))
        .ok_or("missing session/new")?;
    assert_eq!(
        new_req["params"]["systemPrompt"],
        json!({
            "mode": "append",
            "content": [{ "type": "text", "text": "你是 AquaBot 助手" }]
        })
    );

    let mode_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/set_mode"))
        .collect();
    assert_eq!(mode_reqs.len(), 2);
    assert_eq!(mode_reqs[0]["params"]["sessionId"], "sess-123");
    assert_eq!(mode_reqs[0]["params"]["modeId"], "agent-full-access");
    assert_eq!(mode_reqs[1]["params"]["modeId"], "read-only");

    let model_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/set_config_option"))
        .collect();
    assert_eq!(model_reqs.len(), 2);
    assert_eq!(model_reqs[0]["params"]["sessionId"], "sess-123");
    assert_eq!(model_reqs[0]["params"]["configId"], "model");
    assert_eq!(model_reqs[0]["params"]["value"], "gpt-5.4-mini");
    assert_eq!(model_reqs[1]["params"]["configId"], "model");
    assert_eq!(model_reqs[1]["params"]["value"], "gpt-5.4");
    Ok(())
}

#[tokio::test]
async fn session_new_retries_without_system_prompt_on_invalid_params() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            reject_system_prompt: true,
            include_session_meta: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: Some("需要回退的系统提示词".to_string()),
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(session.session_id(), "sess-123");
    assert!(!session.system_prompt_applied());
    assert_eq!(session.meta().current_mode.as_deref(), Some("read-only"));
    assert_eq!(session.meta().current_model.as_deref(), Some("gpt-5.4"));
    session.close().await.unwrap();

    let posts = state.received_posts.lock().await;
    let new_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/new"))
        .collect();
    assert_eq!(new_reqs.len(), 2);
    assert!(new_reqs[0]["params"].get("systemPrompt").is_some());
    assert!(new_reqs[1]["params"].get("systemPrompt").is_none());
}

#[tokio::test]
async fn session_new_skips_system_prompt_when_initialize_lacks_capability() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            omit_system_prompt_cap: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "opencode".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: Some("需要降级注入的设定".to_string()),
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();
    assert!(!session.system_prompt_applied());
    session.close().await.unwrap();

    let posts = state.received_posts.lock().await;
    let new_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/new"))
        .collect();
    assert_eq!(new_reqs.len(), 1);
    assert!(new_reqs[0]["params"].get("systemPrompt").is_none());
}

#[tokio::test]
async fn open_session_ignores_unsupported_initial_mode_and_model() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            reject_config_rpcs: true,
            include_session_meta: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: Some("agent-full-access".to_string()),
            model: Some("gpt-5.4-mini".to_string()),
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(session.meta().current_mode.as_deref(), Some("read-only"));
    assert_eq!(session.meta().current_model.as_deref(), Some("gpt-5.4"));

    let err = session.set_mode("agent-full-access").await.unwrap_err();
    assert!(matches!(err, RuntimeError::Rpc { code: -32601, .. }));
    session.close().await.unwrap();
}

#[tokio::test]
async fn set_model_uses_custom_config_id_from_session_meta() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            include_session_meta: true,
            model_config_id: Some("primary_model"),
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "claude".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: Some("gpt-5.4-mini".to_string()),
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(
        session.meta().model_config_id.as_deref(),
        Some("primary_model")
    );
    assert_eq!(
        session.meta().current_model.as_deref(),
        Some("gpt-5.4-mini")
    );

    session.set_model("gpt-5.4").await.unwrap();
    session.close().await.unwrap();

    let posts = state.received_posts.lock().await;
    let model_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/set_config_option"))
        .collect();
    assert_eq!(model_reqs.len(), 2);
    assert_eq!(model_reqs[0]["params"]["configId"], "primary_model");
    assert_eq!(model_reqs[0]["params"]["value"], "gpt-5.4-mini");
    assert_eq!(model_reqs[1]["params"]["configId"], "primary_model");
    assert_eq!(model_reqs[1]["params"]["value"], "gpt-5.4");
}

#[tokio::test]
async fn set_model_falls_back_to_legacy_session_set_model_on_method_not_found() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            include_session_meta: true,
            legacy_set_model_only: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "codex".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: Some("gpt-5.4-mini".to_string()),
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(
        session.meta().current_model.as_deref(),
        Some("gpt-5.4-mini")
    );

    session.set_model("gpt-5.4").await.unwrap();
    session.close().await.unwrap();

    let posts = state.received_posts.lock().await;
    let cfg_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/set_config_option"))
        .collect();
    let legacy_reqs: Vec<&Value> = posts
        .iter()
        .filter(|p| p.get("method").and_then(Value::as_str) == Some("session/set_model"))
        .collect();
    assert_eq!(cfg_reqs.len(), 2);
    assert_eq!(legacy_reqs.len(), 2);
    assert_eq!(legacy_reqs[0]["params"]["sessionId"], "sess-123");
    assert_eq!(legacy_reqs[0]["params"]["modelId"], "gpt-5.4-mini");
    assert_eq!(legacy_reqs[1]["params"]["modelId"], "gpt-5.4");
}

#[tokio::test]
async fn open_session_skips_unknown_mode_and_degrades_arbitrary_rpc_error() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            include_session_meta: true,
            config_rpc_error_code: Some(-32000),
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();

    let session = client
        .open_session(OpenSessionRequest {
            agent: "claude".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: Some("codex-only-mode".to_string()),
            model: Some("gpt-5.4-mini".to_string()),
            effort: None,
        })
        .await
        .unwrap();
    assert_eq!(session.meta().current_mode.as_deref(), Some("read-only"));
    assert_eq!(session.meta().current_model.as_deref(), Some("gpt-5.4"));
    session.close().await.unwrap();

    let posts = state.received_posts.lock().await;
    assert!(!posts
        .iter()
        .any(|p| p.get("method").and_then(Value::as_str) == Some("session/set_mode")));
    assert!(posts
        .iter()
        .any(|p| p.get("method").and_then(Value::as_str) == Some("session/set_config_option")));
}

#[tokio::test]
async fn prompt_completes_via_sse_even_when_post_hangs() {
    let state = MockState::with_behavior(
        "tok",
        SseMode::Normal,
        MockBehavior {
            hang_prompt_post: true,
            ..MockBehavior::default()
        },
    );
    let base_url = spawn_mock_server(Arc::clone(&state)).await.unwrap();
    let client = RuntimeClient::new(RuntimeConfig {
        base_url,
        token: Some("tok".to_string()),
    })
    .unwrap();
    let session = client
        .open_session(OpenSessionRequest {
            agent: "agy".to_string(),
            cwd: "/workspace".to_string(),
            mcp_servers: Vec::new(),
            system_prompt: None,
            mode: None,
            model: None,
            effort: None,
        })
        .await
        .unwrap();
    let stop = tokio::time::timeout(Duration::from_secs(3), session.prompt("长耗时任务"))
        .await
        .expect("SSE 响应到达后不应被挂起的 POST 阻塞")
        .unwrap();
    assert_eq!(stop, "end_turn");
    session.close().await.unwrap();
}
