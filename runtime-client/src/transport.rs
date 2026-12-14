use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Client, RequestBuilder};
use serde_json::{json, Value};
use tokio::sync::{broadcast, oneshot, Mutex};
use tokio::task::AbortHandle;

use crate::error::RuntimeError;
use crate::rpc::{
    apply_auth, await_rpc_outcome, delete_acp, handle_rpc_http_response, send_initialize,
    RpcDelivery, SHORT_REQUEST_TIMEOUT,
};
use crate::stream::{connect_sse, spawn_sse_loop, PendingMap, SseLoopConfig};
use crate::types::RuntimeEvent;

const EVENT_CHANNEL_CAPACITY: usize = 256;

pub(crate) struct AcpTransport {
    http: Client,
    acp_url: String,
    token: Option<String>,
    next_id: AtomicU64,
    pending: PendingMap,
    events_tx: broadcast::Sender<RuntimeEvent>,
    closed: Arc<AtomicBool>,
    sse_abort: AbortHandle,
    supports_system_prompt: bool,
}

impl AcpTransport {
    pub(crate) async fn bootstrap(
        http: Client,
        acp_url: String,
        token: Option<String>,
        agent: &str,
    ) -> Result<Self, RuntimeError> {
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (events_tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let closed = Arc::new(AtomicBool::new(false));
        let next_id = AtomicU64::new(1);
        let init_id = next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        pending.lock().await.insert(init_id, tx);

        let wait_sse =
            match send_initialize(&http, &acp_url, token.as_deref(), agent, init_id).await {
                Ok(resp) => handle_rpc_http_response(resp, init_id, &pending).await?,
                Err(err) => {
                    pending.lock().await.remove(&init_id);
                    return Err(err);
                }
            };

        let sse_response = match connect_sse(&http, &acp_url, token.as_deref(), None).await {
            Ok(resp) => resp,
            Err(err) => {
                let _ = delete_acp(&http, &acp_url, token.as_deref()).await;
                return Err(err);
            }
        };
        let mut transport = Self::from_sse(
            (http, acp_url, token),
            sse_response,
            (pending, events_tx, closed, next_id),
        );
        let init_val = match wait_sse {
            RpcDelivery::Immediate(val) => val,
            RpcDelivery::Pending => match await_rpc_outcome(rx).await {
                Ok(val) => val,
                Err(err) => {
                    let _ = transport.close().await;
                    return Err(err);
                }
            },
        };
        transport.supports_system_prompt = parse_supports_system_prompt(&init_val);
        Ok(transport)
    }

    pub(crate) async fn reattach(
        http: Client,
        acp_url: String,
        token: Option<String>,
    ) -> Result<Self, RuntimeError> {
        let sse = connect_sse(&http, &acp_url, token.as_deref(), None).await?;
        let (pending, (events_tx, _), closed) = (
            Arc::new(Mutex::new(HashMap::new())),
            broadcast::channel(EVENT_CHANNEL_CAPACITY),
            Arc::new(AtomicBool::new(false)),
        );
        let t = Self::from_sse(
            (http, acp_url, token),
            sse,
            (pending, events_tx, closed, AtomicU64::new(100_000)),
        );
        tokio::time::sleep(std::time::Duration::from_millis(180)).await;
        if t.is_closed() {
            return Err(RuntimeError::StreamClosed);
        }
        Ok(t)
    }

    fn from_sse(
        (http, acp_url, token): (Client, String, Option<String>),
        sse_response: reqwest::Response,
        (pending, events_tx, closed, next_id): (
            PendingMap,
            broadcast::Sender<RuntimeEvent>,
            Arc<AtomicBool>,
            AtomicU64,
        ),
    ) -> Self {
        let sse_abort = spawn_sse_loop(
            sse_response,
            SseLoopConfig {
                http: http.clone(),
                url: acp_url.clone(),
                token: token.clone(),
                pending: Arc::clone(&pending),
                events_tx: events_tx.clone(),
                closed: Arc::clone(&closed),
            },
        );
        Self {
            http,
            acp_url,
            token,
            next_id,
            pending,
            events_tx,
            closed,
            sse_abort,
            supports_system_prompt: false,
        }
    }

    pub(crate) fn supports_system_prompt(&self) -> bool {
        self.supports_system_prompt
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<RuntimeEvent> {
        self.events_tx.subscribe()
    }

    pub(crate) fn emit_event(&self, event: RuntimeEvent) {
        let _ = self.events_tx.send(event);
    }

    pub(crate) async fn rpc_call(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, RuntimeError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = oneshot::channel();
        {
            let mut guard = self.pending.lock().await;
            if self.closed.load(Ordering::Acquire) {
                return Err(RuntimeError::StreamClosed);
            }
            guard.insert(id, tx);
        }
        let payload = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let post_fut = async {
            let resp = self
                .post_json(&payload)
                .send()
                .await
                .map_err(RuntimeError::Transport)?;
            handle_rpc_http_response(resp, id, &self.pending).await
        };
        tokio::pin!(post_fut);
        let delivery = tokio::select! {
            sse = &mut rx => return sse.unwrap_or(Err(RuntimeError::StreamClosed)),
            res = &mut post_fut => match res {
                Ok(delivery) => delivery,
                Err(err) => {
                    self.pending.lock().await.remove(&id);
                    return rx.try_recv().unwrap_or(Err(err));
                }
            }
        };
        match delivery {
            RpcDelivery::Immediate(value) => Ok(value),
            RpcDelivery::Pending => await_rpc_outcome(rx).await,
        }
    }

    pub(crate) async fn send_fire_and_forget(&self, payload: Value) -> Result<(), RuntimeError> {
        let resp = self
            .post_json(&payload)
            .timeout(SHORT_REQUEST_TIMEOUT)
            .send()
            .await?;
        crate::client::ensure_success_text(resp).await.map(|_| ())
    }

    pub(crate) async fn close(&self) -> Result<(), RuntimeError> {
        self.closed.store(true, Ordering::Release);
        self.sse_abort.abort();
        self.pending.lock().await.clear();
        delete_acp(&self.http, &self.acp_url, self.token.as_deref()).await
    }

    fn post_json(&self, payload: &Value) -> RequestBuilder {
        apply_auth(
            self.http
                .post(&self.acp_url)
                .header(CONTENT_TYPE, "application/json")
                .header(ACCEPT, "application/json")
                .json(payload),
            self.token.as_deref(),
        )
    }
}

impl Drop for AcpTransport {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.sse_abort.abort();
    }
}

fn parse_supports_system_prompt(val: &Value) -> bool {
    match val.pointer("/agentCapabilities/sessionCapabilities/systemPrompt") {
        Some(Value::Bool(enabled)) => *enabled,
        Some(Value::Object(map)) => map.get("append").and_then(Value::as_bool).unwrap_or(true),
        _ => false,
    }
}
