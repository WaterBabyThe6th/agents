use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::error::RuntimeError;
use crate::meta::parse_session_meta;
use crate::rpc::SHORT_REQUEST_TIMEOUT;
use crate::session::RuntimeSession;
use crate::session_config::{apply_initial_options, normalize_optional};
use crate::transport::AcpTransport;
use crate::types::{AgentInfo, OpenSessionRequest, RuntimeConfig, SessionMeta};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct RuntimeClient {
    pub(crate) http: Client,
    pub(crate) base_url: String,
    pub(crate) token: Option<String>,
}

impl RuntimeClient {
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        let base_url = config.base_url.trim().trim_end_matches('/').to_string();
        if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
            return Err(RuntimeError::InvalidConfig(
                "base_url 必须以 http:// 或 https:// 开头".into(),
            ));
        }
        let token = config
            .token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        let http = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            http,
            base_url,
            token,
        })
    }

    pub async fn health(&self) -> Result<(), RuntimeError> {
        let val: Value = self
            .send_json(
                self.http
                    .get(self.endpoint("/v1/health"))
                    .timeout(SHORT_REQUEST_TIMEOUT),
            )
            .await
            .map_err(|e| match e {
                RuntimeError::Decode(_) => RuntimeError::Protocol("健康检查返回格式无效".into()),
                other => other,
            })?;
        match val.get("status").and_then(Value::as_str) {
            Some("ok") => Ok(()),
            Some(s) => Err(RuntimeError::Protocol(format!("健康检查返回异常状态：{s}"))),
            None => Err(RuntimeError::Protocol("健康检查返回格式无效".into())),
        }
    }

    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>, RuntimeError> {
        let mut val: Value = self
            .send_json(
                self.http
                    .get(self.endpoint("/v1/agents"))
                    .timeout(SHORT_REQUEST_TIMEOUT),
            )
            .await?;
        serde_json::from_value(val["agents"].take())
            .map_err(|e| RuntimeError::Decode(e.to_string()))
    }

    pub async fn open_session(
        &self,
        request: OpenSessionRequest,
    ) -> Result<RuntimeSession, RuntimeError> {
        self.open_session_with_resume(request, None, None).await
    }

    pub async fn open_session_with_resume(
        &self,
        request: OpenSessionRequest,
        resume_sid: Option<&str>,
        prev_server: Option<&str>,
    ) -> Result<RuntimeSession, RuntimeError> {
        if request.agent.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig("agent 不能为空".into()));
        }
        if request.cwd.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig("cwd 不能为空".into()));
        }
        let rsid = normalize_optional(resume_sid);
        if let (Some(sid), Some(old_srv)) = (rsid, normalize_optional(prev_server)) {
            if let Ok(sess) = self.try_reattach(old_srv, sid, &request).await {
                return Ok(sess);
            }
        }
        let server_id = Uuid::new_v4().to_string();
        let acp_url = format!("{}/v1/acp/{server_id}", self.base_url);
        let http = self.http.clone();
        let tok = self.token.clone();
        let transport = AcpTransport::bootstrap(http, acp_url, tok, &request.agent).await?;
        match setup_acp_session(&transport, request, rsid).await {
            Ok((sid, resumed, sp_ok, meta)) => Ok(RuntimeSession::new(
                sid,
                server_id,
                (resumed, sp_ok),
                meta,
                transport,
            )),
            Err(err) => {
                let _ = transport.close().await;
                Err(err)
            }
        }
    }

    async fn try_reattach(
        &self,
        old_server_id: &str,
        session_id: &str,
        req: &OpenSessionRequest,
    ) -> Result<RuntimeSession, RuntimeError> {
        let url = format!("{}/v1/acp/{old_server_id}", self.base_url);
        let transport = AcpTransport::reattach(self.http.clone(), url, self.token.clone()).await?;
        let mut meta = SessionMeta::default();
        let fut = apply_initial_options(&transport, session_id, req, &mut meta);
        if !matches!(
            tokio::time::timeout(Duration::from_secs(5), fut).await,
            Ok(Ok(()))
        ) {
            tracing::warn!(session_id, "热重连会话后同步选项失败，将改走重建");
            return Err(RuntimeError::StreamClosed);
        }
        Ok(RuntimeSession::new(
            session_id.into(),
            old_server_id.into(),
            (true, true),
            meta,
            transport,
        ))
    }
}

async fn setup_acp_session(
    transport: &AcpTransport,
    mut req: OpenSessionRequest,
    resume_sid: Option<&str>,
) -> Result<(String, bool, bool, SessionMeta), RuntimeError> {
    let mcps: Vec<Value> = std::mem::take(&mut req.mcp_servers)
        .into_iter()
        .map(|s| json!({ "type": "http", "name": s.name, "url": s.url, "headers": s.headers }))
        .collect();
    let (sid, resumed, sp_ok, result) = if let Some((s, v)) =
        try_resume_acp(transport, resume_sid, &req.cwd, &mcps).await
    {
        (s, true, true, v)
    } else {
        let (v, ok) =
            create_acp_session(transport, &req.cwd, &mcps, req.system_prompt.as_deref()).await?;
        let s = v
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| RuntimeError::Protocol("session/new 响应缺少 sessionId 字段".into()))?;
        (s, false, ok, v)
    };
    let mut meta = parse_session_meta(&result);
    apply_initial_options(transport, &sid, &req, &mut meta).await?;
    Ok((sid, resumed, sp_ok, meta))
}

async fn try_resume_acp(
    transport: &AcpTransport,
    resume_sid: Option<&str>,
    cwd: &str,
    mcps: &[Value],
) -> Option<(String, Value)> {
    let sid = resume_sid?;
    let params = json!({ "sessionId": sid, "cwd": cwd, "mcpServers": mcps });
    for method in ["session/resume", "session/load"] {
        let fut = transport.rpc_call(method, params.clone());
        match tokio::time::timeout(Duration::from_secs(6), fut).await {
            Ok(Ok(val)) => return Some((sid.to_owned(), val)),
            Ok(Err(RuntimeError::Rpc { code: -32601, .. })) if method == "session/resume" => {}
            Ok(Err(err)) => {
                tracing::warn!(session_id = sid, method, "恢复历史 ACP 会话失败：{err}");
                break;
            }
            Err(_) => {
                tracing::warn!(
                    session_id = sid,
                    method,
                    "恢复历史 ACP 会话超时，改走新建并回灌"
                );
                break;
            }
        }
    }
    None
}

async fn create_acp_session(
    transport: &AcpTransport,
    cwd: &str,
    mcps: &[Value],
    system_prompt: Option<&str>,
) -> Result<(Value, bool), RuntimeError> {
    let base = json!({ "cwd": cwd, "mcpServers": mcps });
    let Some(text) = normalize_optional(system_prompt) else {
        return Ok((transport.rpc_call("session/new", base).await?, true));
    };
    if !transport.supports_system_prompt() {
        return Ok((transport.rpc_call("session/new", base).await?, false));
    }
    let sp = json!({ "mode": "append", "content": [{ "type": "text", "text": text }] });
    let with_p = json!({ "cwd": cwd, "mcpServers": mcps, "systemPrompt": sp });
    match transport.rpc_call("session/new", with_p).await {
        Ok(value) => Ok((value, true)),
        Err(RuntimeError::Rpc {
            code: -32602,
            message,
        }) => {
            tracing::warn!(reason = %message, "运行时拒绝 systemPrompt，回退至首轮预设注入");
            Ok((transport.rpc_call("session/new", base).await?, false))
        }
        Err(err) => Err(err),
    }
}

pub(crate) async fn ensure_success_text(res: reqwest::Response) -> Result<String, RuntimeError> {
    let (status, body) = (res.status(), res.text().await?);
    if status.is_success() {
        Ok(body)
    } else {
        Err(RuntimeError::HttpStatus {
            status: status.as_u16(),
            body,
        })
    }
}
