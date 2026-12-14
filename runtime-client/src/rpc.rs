use crate::error::RuntimeError;
use crate::parser::parse_rpc_outcome;
use crate::stream::{PendingMap, RpcOutcome};
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::oneshot;

pub(crate) const SHORT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) enum RpcDelivery {
    Immediate(Value),
    Pending,
}

pub(crate) fn apply_auth(b: RequestBuilder, token: Option<&str>) -> RequestBuilder {
    match token {
        Some(t) => b.bearer_auth(t),
        None => b,
    }
}

pub(crate) async fn delete_acp(
    http: &Client,
    url: &str,
    tok: Option<&str>,
) -> Result<(), RuntimeError> {
    let resp = apply_auth(http.delete(url).timeout(SHORT_REQUEST_TIMEOUT), tok)
        .send()
        .await?;
    if resp.status() == StatusCode::NOT_FOUND {
        return Ok(());
    }
    crate::client::ensure_success_text(resp).await.map(|_| ())
}

pub(crate) async fn send_initialize(
    http: &Client,
    url: &str,
    tok: Option<&str>,
    agent: &str,
    id: u64,
) -> Result<Response, RuntimeError> {
    let payload = json!({
        "jsonrpc": "2.0", "id": id, "method": "initialize",
        "params": { "protocolVersion": 1, "clientInfo": { "name": "personal-agent", "version": "0.1.0" } }
    });
    let req = apply_auth(
        http.post(url)
            .query(&[("agent", agent)])
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .json(&payload),
        tok,
    );
    Ok(req.send().await?)
}

pub(crate) async fn handle_rpc_http_response(
    resp: Response,
    id: u64,
    pending: &PendingMap,
) -> Result<RpcDelivery, RuntimeError> {
    let st = resp.status();
    if !st.is_success() {
        pending.lock().await.remove(&id);
        crate::client::ensure_success_text(resp).await?;
        unreachable!();
    }
    if st == StatusCode::ACCEPTED || st == StatusCode::NO_CONTENT {
        return Ok(RpcDelivery::Pending);
    }
    let body = match resp.text().await {
        Ok(text) => text,
        Err(err) => {
            pending.lock().await.remove(&id);
            return Err(RuntimeError::Transport(err));
        }
    };
    if body.trim().is_empty() {
        return Ok(RpcDelivery::Pending);
    }
    pending.lock().await.remove(&id);
    let env: Value =
        serde_json::from_str(&body).map_err(|e| RuntimeError::Decode(e.to_string()))?;
    Ok(RpcDelivery::Immediate(parse_rpc_outcome(&env)?))
}

pub(crate) async fn await_rpc_outcome(
    rx: oneshot::Receiver<RpcOutcome>,
) -> Result<Value, RuntimeError> {
    rx.await.unwrap_or(Err(RuntimeError::StreamClosed))
}
