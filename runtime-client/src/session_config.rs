use crate::error::RuntimeError;
use crate::meta::merge_config_options;
use crate::transport::AcpTransport;
use crate::types::{OpenSessionRequest, SessionMeta};
use serde_json::{json, Value};

pub(crate) async fn apply_initial_options(
    t: &AcpTransport,
    sid: &str,
    req: &OpenSessionRequest,
    meta: &mut SessionMeta,
) -> Result<(), RuntimeError> {
    apply_initial_mode(t, sid, req.mode.as_deref(), meta).await?;
    apply_initial_model(t, sid, req.model.as_deref(), meta).await?;
    apply_initial_effort(t, sid, req.effort.as_deref(), meta).await
}

pub(crate) async fn rpc_set_model(
    t: &AcpTransport,
    sid: &str,
    cid: Option<&str>,
    mid: &str,
) -> Result<Value, RuntimeError> {
    let p = json!({ "sessionId": sid, "configId": cid.unwrap_or("model"), "value": mid });
    match t.rpc_call("session/set_config_option", p).await {
        Ok(val) => Ok(val),
        Err(RuntimeError::Rpc {
            code: -32601,
            message,
        }) => {
            tracing::warn!(sid, mid, reason = %message, "不支持 set_config_option，回退 set_model");
            t.rpc_call(
                "session/set_model",
                json!({ "sessionId": sid, "modelId": mid }),
            )
            .await
        }
        Err(err) => Err(err),
    }
}

pub(crate) async fn rpc_set_effort(
    t: &AcpTransport,
    sid: &str,
    cid: Option<&str>,
    effort: &str,
) -> Result<Value, RuntimeError> {
    let p =
        json!({ "sessionId": sid, "configId": cid.unwrap_or("thought_level"), "value": effort });
    t.rpc_call("session/set_config_option", p).await
}

pub(crate) fn normalize_optional(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

async fn apply_initial_mode(
    t: &AcpTransport,
    sid: &str,
    mode: Option<&str>,
    meta: &mut SessionMeta,
) -> Result<(), RuntimeError> {
    let Some(mid) = normalize_optional(mode) else {
        return Ok(());
    };
    let Some(target) = meta.resolve_mode_id(&[mid]) else {
        tracing::warn!(sid, mode_id = mid, "当前引擎不支持所请求的权限模式，已跳过");
        return Ok(());
    };
    if meta.current_mode.as_deref() != Some(target.as_str()) {
        let p = json!({ "sessionId": sid, "modeId": target });
        let res = t.rpc_call("session/set_mode", p).await;
        if ignore_initial_rpc_err(res, sid, "mode", &target)?.is_some() {
            meta.current_mode = Some(target);
        }
    }
    Ok(())
}

async fn apply_initial_model(
    t: &AcpTransport,
    sid: &str,
    model: Option<&str>,
    meta: &mut SessionMeta,
) -> Result<(), RuntimeError> {
    let Some(mid) = normalize_optional(model).filter(|m| meta.current_model.as_deref() != Some(*m))
    else {
        return Ok(());
    };
    let res = rpc_set_model(t, sid, meta.model_config_id.as_deref(), mid).await;
    if let Some(val) = ignore_initial_rpc_err(res, sid, "model", mid)? {
        meta.current_model = Some(mid.to_owned());
        merge_config_options(meta, &val);
    }
    Ok(())
}

async fn apply_initial_effort(
    t: &AcpTransport,
    sid: &str,
    effort: Option<&str>,
    meta: &mut SessionMeta,
) -> Result<(), RuntimeError> {
    let Some(raw) = normalize_optional(effort) else {
        return Ok(());
    };
    let Some(target) = meta.resolve_effort_id(raw) else {
        tracing::warn!(sid, effort = raw, "当前模型不支持所请求的思考力度，已跳过");
        return Ok(());
    };
    if meta.current_effort.as_deref() != Some(target.as_str()) {
        let res = rpc_set_effort(t, sid, meta.effort_config_id.as_deref(), &target).await;
        if ignore_initial_rpc_err(res, sid, "effort", &target)?.is_some() {
            meta.current_effort = Some(target);
        }
    }
    Ok(())
}

fn ignore_initial_rpc_err(
    res: Result<Value, RuntimeError>,
    sid: &str,
    kind: &str,
    target: &str,
) -> Result<Option<Value>, RuntimeError> {
    match res {
        Ok(val) => Ok(Some(val)),
        Err(RuntimeError::Rpc { code, message }) => {
            tracing::warn!(sid, kind, target, code, reason = %message, "初始会话配置 RPC 失败，已忽略");
            Ok(None)
        }
        Err(err) => Err(err),
    }
}
