use crate::error::RuntimeError;
use crate::session_config::{rpc_set_effort, rpc_set_model};
use crate::transport::AcpTransport;
use crate::types::{RuntimeEvent, SessionMeta};
use serde_json::{json, Value};
use tokio::sync::broadcast;

pub struct RuntimeSession {
    session_id: String,
    server_id: String,
    resumed: bool,
    system_prompt_applied: bool,
    meta: SessionMeta,
    transport: AcpTransport,
}

impl RuntimeSession {
    pub(crate) fn new(
        session_id: String,
        server_id: String,
        (resumed, system_prompt_applied): (bool, bool),
        meta: SessionMeta,
        transport: AcpTransport,
    ) -> Self {
        Self {
            session_id,
            server_id,
            resumed,
            system_prompt_applied,
            meta,
            transport,
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }
    pub fn server_id(&self) -> &str {
        &self.server_id
    }
    pub fn resumed(&self) -> bool {
        self.resumed
    }
    pub fn system_prompt_applied(&self) -> bool {
        self.system_prompt_applied
    }
    pub fn meta(&self) -> &SessionMeta {
        &self.meta
    }
    pub fn is_closed(&self) -> bool {
        self.transport.is_closed()
    }
    pub fn subscribe(&self) -> broadcast::Receiver<RuntimeEvent> {
        self.transport.subscribe()
    }

    pub async fn set_mode(&self, mode_id: &str) -> Result<(), RuntimeError> {
        let mid = req_str(mode_id, "mode_id")?;
        let p = json!({ "sessionId": self.session_id, "modeId": mid });
        self.transport.rpc_call("session/set_mode", p).await?;
        Ok(())
    }

    pub async fn set_model(&self, model_id: &str) -> Result<(), RuntimeError> {
        let mid = req_str(model_id, "model_id")?;
        rpc_set_model(
            &self.transport,
            &self.session_id,
            self.meta.model_config_id.as_deref(),
            mid,
        )
        .await?;
        Ok(())
    }

    pub async fn set_effort(&self, effort: &str) -> Result<(), RuntimeError> {
        let eff = req_str(effort, "effort")?;
        let target = self
            .meta
            .resolve_effort_id(eff)
            .unwrap_or_else(|| eff.to_owned());
        rpc_set_effort(
            &self.transport,
            &self.session_id,
            self.meta.effort_config_id.as_deref(),
            &target,
        )
        .await?;
        Ok(())
    }

    pub async fn prompt(&self, text: &str) -> Result<String, RuntimeError> {
        self.prompt_with_images(text, &[]).await
    }

    pub async fn prompt_with_images(
        &self,
        text: &str,
        images: &[(&str, &str)],
    ) -> Result<String, RuntimeError> {
        let mut blocks = Vec::with_capacity(images.len() + 1);
        if !text.is_empty() || images.is_empty() {
            blocks.push(json!({ "type": "text", "text": text }));
        }
        for (mime, data) in images {
            blocks.push(json!({ "type": "image", "mimeType": mime, "data": data }));
        }
        let p = json!({ "sessionId": self.session_id, "prompt": blocks });
        let res = self.transport.rpc_call("session/prompt", p).await?;
        let stop_reason = res
            .get("stopReason")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("end_turn")
            .to_owned();
        self.transport.emit_event(RuntimeEvent::TurnCompleted {
            stop_reason: stop_reason.clone(),
        });
        Ok(stop_reason)
    }

    pub async fn cancel(&self) -> Result<(), RuntimeError> {
        let p = json!({ "jsonrpc": "2.0", "method": "session/cancel", "params": { "sessionId": self.session_id } });
        self.transport.send_fire_and_forget(p).await
    }

    pub async fn respond_permission(
        &self,
        request_id: Value,
        option_id: Option<&str>,
    ) -> Result<(), RuntimeError> {
        let outcome = match option_id {
            Some(id) => json!({ "outcome": "selected", "optionId": id }),
            None => json!({ "outcome": "cancelled" }),
        };
        let p = json!({ "jsonrpc": "2.0", "id": request_id, "result": { "outcome": outcome } });
        self.transport.send_fire_and_forget(p).await
    }

    pub async fn close(&self) -> Result<(), RuntimeError> {
        self.transport.close().await
    }
}

fn req_str<'a>(val: &'a str, name: &str) -> Result<&'a str, RuntimeError> {
    let t = val.trim();
    (!t.is_empty())
        .then_some(t)
        .ok_or_else(|| RuntimeError::InvalidConfig(format!("{name} 不能为空")))
}
