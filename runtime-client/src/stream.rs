use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::ACCEPT;
use reqwest::{Client, Response};
use serde_json::Value;
use tokio::sync::{broadcast, oneshot, Mutex};
use tokio::task::AbortHandle;

use crate::error::RuntimeError;
use crate::parser::{parse_sse_payload, ParsedMessage};
use crate::sse::{SseDecoder, SseEvent};
use crate::types::RuntimeEvent;

const INITIAL_BACKOFF_MS: u64 = 200;
const MAX_BACKOFF_MS: u64 = 3_000;
const MAX_RECONNECT_FAILURES: u32 = 8;

pub(crate) type RpcOutcome = Result<Value, RuntimeError>;
pub(crate) type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<RpcOutcome>>>>;

pub(crate) struct SseLoopConfig {
    pub(crate) http: Client,
    pub(crate) url: String,
    pub(crate) token: Option<String>,
    pub(crate) pending: PendingMap,
    pub(crate) events_tx: broadcast::Sender<RuntimeEvent>,
    pub(crate) closed: Arc<AtomicBool>,
}

pub(crate) async fn connect_sse(
    http: &Client,
    url: &str,
    token: Option<&str>,
    last_event_id: Option<&str>,
) -> Result<Response, RuntimeError> {
    let mut b = crate::rpc::apply_auth(http.get(url).header(ACCEPT, "text/event-stream"), token);
    if let Some(id) = last_event_id {
        b = b.header("Last-Event-ID", id);
    }
    let resp = b.send().await?;
    if !resp.status().is_success() {
        crate::client::ensure_success_text(resp).await?;
        unreachable!();
    }
    Ok(resp)
}

pub(crate) fn spawn_sse_loop(initial_response: Response, config: SseLoopConfig) -> AbortHandle {
    tokio::spawn(async move {
        let (mut active, mut last_id) = (Some(initial_response), None);
        loop {
            if let Some(resp) = active.take() {
                consume_response(resp, &config, &mut last_id).await;
            }
            match reconnect_with_backoff(&config, last_id.as_deref()).await {
                Some(resp) => active = Some(resp),
                None => break,
            }
        }
    })
    .abort_handle()
}

async fn reconnect_with_backoff(
    config: &SseLoopConfig,
    last_event_id: Option<&str>,
) -> Option<Response> {
    let mut backoff_ms = INITIAL_BACKOFF_MS;
    for attempt in 1..=MAX_RECONNECT_FAILURES {
        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        match connect_sse(
            &config.http,
            &config.url,
            config.token.as_deref(),
            last_event_id,
        )
        .await
        {
            Ok(resp) => return Some(resp),
            Err(RuntimeError::HttpStatus {
                status: 404 | 410, ..
            }) => {
                finish_stream(config, "运行时会话已不存在，事件流终止".to_string()).await;
                return None;
            }
            Err(err) => {
                tracing::warn!(error = %err, attempt, "SSE 重连失败");
                if attempt == MAX_RECONNECT_FAILURES {
                    finish_stream(config, format!("SSE 事件流重连失败：{err}")).await;
                    return None;
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
            }
        }
    }
    None
}

async fn finish_stream(config: &SseLoopConfig, message: String) {
    config.closed.store(true, Ordering::Release);
    config.pending.lock().await.clear();
    let _ = config.events_tx.send(RuntimeEvent::Error { message });
}

async fn consume_response(
    response: Response,
    config: &SseLoopConfig,
    last_event_id: &mut Option<String>,
) {
    let mut stream = response.bytes_stream();
    let mut decoder = SseDecoder::new();
    while let Some(item) = stream.next().await {
        match item {
            Ok(chunk) => {
                for event in decoder.push(&chunk) {
                    dispatch_sse_event(event, config, last_event_id).await;
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "读取 SSE 数据流失败");
                break;
            }
        }
    }
}

async fn dispatch_sse_event(
    event: SseEvent,
    config: &SseLoopConfig,
    last_event_id: &mut Option<String>,
) {
    if let Some(id) = event.id {
        *last_event_id = Some(id);
    }
    match parse_sse_payload(&event.data) {
        Ok(ParsedMessage::Event(ev)) => {
            let _ = config.events_tx.send(ev);
        }
        Ok(ParsedMessage::Response { id, outcome }) => {
            if let Some(tx) = config.pending.lock().await.remove(&id) {
                let _ = tx.send(outcome);
            }
        }
        Ok(ParsedMessage::Ignored) => {}
        Err(err) => tracing::warn!(error = %err, "忽略无法解析的 SSE 消息"),
    }
}
