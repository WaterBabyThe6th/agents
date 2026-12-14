use std::fmt::Write;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};
use reqwest::{Body, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use crate::client::{ensure_success_text, RuntimeClient};
use crate::error::RuntimeError;
use crate::ops_types::{
    parse_process_logs, parse_process_run_output, ProcessRunOutput, RuntimeProcessInfo,
    RuntimeProcessLog,
};
use crate::rpc::{apply_auth, SHORT_REQUEST_TIMEOUT};

const INSTALL_TIMEOUT: Duration = Duration::from_secs(900);
const FILE_TIMEOUT: Duration = Duration::from_secs(1800);
const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_secs(120);
const RUN_TIMEOUT_MARGIN: Duration = Duration::from_secs(15);

impl RuntimeClient {
    pub(crate) fn endpoint(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.base_url)
    }

    async fn send_raw(&self, req: RequestBuilder) -> Result<Response, RuntimeError> {
        Ok(apply_auth(req, self.token.as_deref()).send().await?)
    }

    async fn send_ok(&self, req: RequestBuilder) -> Result<String, RuntimeError> {
        ensure_success_text(self.send_raw(req).await?).await
    }

    pub(crate) async fn send_json<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
    ) -> Result<T, RuntimeError> {
        let body = self.send_ok(req).await?;
        serde_json::from_str(&body).map_err(|e| RuntimeError::Decode(e.to_string()))
    }

    async fn send_ok_or_404(&self, req: RequestBuilder) -> Result<(), RuntimeError> {
        let resp = self.send_raw(req).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        ensure_success_text(resp).await.map(|_| ())
    }

    async fn put_file_body(
        &self,
        path: &str,
        timeout: Duration,
        body: Body,
    ) -> Result<(), RuntimeError> {
        validate_non_empty(path, "path")?;
        let req = self
            .http
            .put(self.endpoint("/v1/fs/file"))
            .query(&[("path", path)])
            .header(CONTENT_TYPE, "application/octet-stream")
            .timeout(timeout)
            .body(body);
        self.send_ok(req).await.map(|_| ())
    }

    pub async fn install_agent(&self, agent: &str) -> Result<(), RuntimeError> {
        let seg = encode_path_segment(agent, "agent")?;
        let req = self
            .http
            .post(self.endpoint(&format!("/v1/agents/{seg}/install")))
            .timeout(INSTALL_TIMEOUT)
            .json(&json!({}));
        self.send_ok(req).await.map(|_| ())
    }

    pub async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), RuntimeError> {
        self.put_file_body(path, SHORT_REQUEST_TIMEOUT, Body::from(bytes.to_vec()))
            .await
    }

    pub async fn write_file_stream<S, E>(&self, path: &str, stream: S) -> Result<(), RuntimeError>
    where
        S: Stream<Item = Result<Bytes, E>> + Send + Sync + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.put_file_body(path, FILE_TIMEOUT, Body::wrap_stream(stream))
            .await
    }

    pub async fn read_file_stream(
        &self,
        path: &str,
    ) -> Result<
        (
            Option<u64>,
            impl Stream<Item = Result<Bytes, RuntimeError>> + Send,
        ),
        RuntimeError,
    > {
        validate_non_empty(path, "path")?;
        let req = self
            .http
            .get(self.endpoint("/v1/fs/file"))
            .query(&[("path", path)])
            .timeout(FILE_TIMEOUT);
        let resp = self.send_raw(req).await?;
        if !resp.status().is_success() {
            ensure_success_text(resp).await?;
            unreachable!();
        }
        let len = resp
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse().ok());
        Ok((len, resp.bytes_stream().map_err(RuntimeError::from)))
    }

    pub async fn stat_file(&self, path: &str) -> Result<Option<(String, u64)>, RuntimeError> {
        validate_non_empty(path, "path")?;
        let req = self
            .http
            .get(self.endpoint("/v1/fs/stat"))
            .query(&[("path", path)])
            .timeout(SHORT_REQUEST_TIMEOUT);
        let resp = self.send_raw(req).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let body = ensure_success_text(resp).await?;
        let val: Value =
            serde_json::from_str(&body).map_err(|e| RuntimeError::Decode(e.to_string()))?;
        Ok(Some((
            val["entryType"].as_str().unwrap_or("file").to_owned(),
            val["size"].as_u64().unwrap_or(0),
        )))
    }

    pub async fn delete_entry(&self, path: &str, recursive: bool) -> Result<(), RuntimeError> {
        validate_non_empty(path, "path")?;
        let flag = if recursive { "true" } else { "false" };
        let req = self
            .http
            .delete(self.endpoint("/v1/fs/entry"))
            .query(&[("path", path), ("recursive", flag)])
            .timeout(SHORT_REQUEST_TIMEOUT);
        self.send_ok_or_404(req).await
    }

    pub async fn run_process(
        &self,
        command: &str,
        args: &[&str],
        timeout_ms: Option<u64>,
    ) -> Result<ProcessRunOutput, RuntimeError> {
        validate_non_empty(command, "command")?;
        let timeout = timeout_ms.map_or(DEFAULT_RUN_TIMEOUT, |ms| {
            Duration::from_millis(ms).saturating_add(RUN_TIMEOUT_MARGIN)
        });
        let mut payload = json!({ "command": command, "args": args });
        if let Some(ms) = timeout_ms {
            payload["timeoutMs"] = json!(ms);
        }
        let req = self
            .http
            .post(self.endpoint("/v1/processes/run"))
            .timeout(timeout)
            .json(&payload);
        parse_process_run_output(&self.send_ok(req).await?)
    }

    pub async fn start_process(
        &self,
        command: &str,
        args: &[&str],
        tty: bool,
        interactive: bool,
    ) -> Result<RuntimeProcessInfo, RuntimeError> {
        validate_non_empty(command, "command")?;
        let payload =
            json!({ "command": command, "args": args, "tty": tty, "interactive": interactive });
        self.send_json(
            self.http
                .post(self.endpoint("/v1/processes"))
                .timeout(SHORT_REQUEST_TIMEOUT)
                .json(&payload),
        )
        .await
    }

    pub async fn get_process(&self, id: &str) -> Result<RuntimeProcessInfo, RuntimeError> {
        let seg = encode_path_segment(id, "process id")?;
        self.send_json(
            self.http
                .get(self.endpoint(&format!("/v1/processes/{seg}")))
                .timeout(SHORT_REQUEST_TIMEOUT),
        )
        .await
    }

    pub async fn get_process_logs(
        &self,
        id: &str,
        stream: &str,
        since: Option<u64>,
    ) -> Result<Vec<RuntimeProcessLog>, RuntimeError> {
        let seg = encode_path_segment(id, "process id")?;
        let mut query = vec![("stream", stream.to_string())];
        if let Some(seq) = since {
            query.push(("since", seq.to_string()));
        }
        let req = self
            .http
            .get(self.endpoint(&format!("/v1/processes/{seg}/logs")))
            .query(&query)
            .timeout(SHORT_REQUEST_TIMEOUT);
        parse_process_logs(&self.send_ok(req).await?)
    }

    pub async fn send_process_input(&self, id: &str, data: &str) -> Result<(), RuntimeError> {
        let seg = encode_path_segment(id, "process id")?;
        let req = self
            .http
            .post(self.endpoint(&format!("/v1/processes/{seg}/input")))
            .timeout(SHORT_REQUEST_TIMEOUT)
            .json(&json!({ "data": data, "encoding": "utf8" }));
        self.send_ok(req).await.map(|_| ())
    }

    pub async fn kill_process(&self, id: &str) -> Result<(), RuntimeError> {
        let seg = encode_path_segment(id, "process id")?;
        let req = self
            .http
            .post(self.endpoint(&format!("/v1/processes/{seg}/kill")))
            .timeout(SHORT_REQUEST_TIMEOUT);
        self.send_ok_or_404(req).await
    }
}

fn validate_non_empty(value: &str, field: &str) -> Result<(), RuntimeError> {
    if value.trim().is_empty() {
        return Err(RuntimeError::InvalidConfig(format!("{field} 不能为空")));
    }
    Ok(())
}

fn encode_path_segment(raw: &str, field: &str) -> Result<String, RuntimeError> {
    validate_non_empty(raw, field)?;
    let mut out = String::with_capacity(raw.len());
    for byte in raw.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(*byte));
        } else {
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    Ok(out)
}
