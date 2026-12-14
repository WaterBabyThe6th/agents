use serde_json::Value;

use crate::error::RuntimeError;
use crate::types::{RuntimeEvent, RuntimePermissionOption};

#[derive(Debug)]
pub(crate) enum ParsedMessage {
    Event(RuntimeEvent),
    Response {
        id: u64,
        outcome: Result<Value, RuntimeError>,
    },
    Ignored,
}

pub(crate) fn parse_rpc_outcome(envelope: &Value) -> Result<Value, RuntimeError> {
    if let Some(err) = envelope.get("error").filter(|v| !v.is_null()) {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("未知 RPC 错误")
            .to_string();
        return Err(RuntimeError::Rpc { code, message });
    }
    if let Some(result) = envelope.get("result") {
        return Ok(result.clone());
    }
    Err(RuntimeError::Protocol(
        "JSON-RPC 响应缺少 result 或 error 字段".to_string(),
    ))
}

pub(crate) fn parse_sse_payload(data: &str) -> Result<ParsedMessage, RuntimeError> {
    let trimmed = data.trim();
    if trimmed.is_empty() {
        return Ok(ParsedMessage::Ignored);
    }
    let envelope: Value =
        serde_json::from_str(trimmed).map_err(|err| RuntimeError::Decode(err.to_string()))?;

    if let Some(method) = envelope.get("method").and_then(Value::as_str) {
        return Ok(parse_method_message(method, &envelope));
    }
    if let Some(id) = extract_numeric_id(&envelope) {
        if envelope.get("result").is_some() || envelope.get("error").is_some() {
            return Ok(ParsedMessage::Response {
                id,
                outcome: parse_rpc_outcome(&envelope),
            });
        }
    }
    Ok(ParsedMessage::Ignored)
}

fn extract_numeric_id(envelope: &Value) -> Option<u64> {
    let id = envelope.get("id")?;
    id.as_u64()
        .or_else(|| id.as_str().and_then(|raw| raw.parse::<u64>().ok()))
}

fn parse_method_message(method: &str, envelope: &Value) -> ParsedMessage {
    match method {
        "session/update" => parse_session_update(envelope.get("params"))
            .map_or(ParsedMessage::Ignored, ParsedMessage::Event),
        "session/request_permission" => {
            parse_permission_request(envelope).map_or(ParsedMessage::Ignored, ParsedMessage::Event)
        }
        _ => ParsedMessage::Ignored,
    }
}

fn parse_session_update(params: Option<&Value>) -> Option<RuntimeEvent> {
    let update = params?.get("update")?;
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "agent_message_chunk" => {
            extract_content_text(update).map(|text| RuntimeEvent::TextDelta { text })
        }
        "agent_thought_chunk" => {
            extract_content_text(update).map(|text| RuntimeEvent::ThoughtDelta { text })
        }
        "tool_call" => Some(parse_tool_call(update)),
        "tool_call_update" => Some(parse_tool_call_update(update)),
        "session_info_update" => parse_title_update(update),
        _ => None,
    }
}

fn extract_content_text(update: &Value) -> Option<String> {
    let text = update.get("content")?.get("text")?.as_str()?;
    if text.is_empty() {
        return None;
    }
    Some(text.to_string())
}

fn parse_tool_call(update: &Value) -> RuntimeEvent {
    RuntimeEvent::ToolCall {
        tool_call_id: str_field(update, "toolCallId"),
        title: str_field(update, "title"),
        kind: str_field(update, "kind"),
        status: opt_str(update, "status").unwrap_or_else(|| "pending".into()),
        raw_input: non_null(update, "rawInput"),
    }
}

fn parse_tool_call_update(update: &Value) -> RuntimeEvent {
    RuntimeEvent::ToolCallUpdate {
        tool_call_id: str_field(update, "toolCallId"),
        title: opt_str(update, "title"),
        status: opt_str(update, "status"),
        raw_output: non_null(update, "rawOutput").or_else(|| non_null(update, "content")),
    }
}

fn parse_title_update(update: &Value) -> Option<RuntimeEvent> {
    let title = opt_str(update, "title")?;
    let t = title.trim();
    (!t.is_empty()).then(|| RuntimeEvent::TitleUpdated { title: t.into() })
}

fn parse_permission_request(envelope: &Value) -> Option<RuntimeEvent> {
    let request_id = non_null(envelope, "id")?;
    let params = envelope.get("params");
    let tc = params.and_then(|p| p.get("toolCall"));
    let title = tc
        .and_then(|v| opt_str(v, "title"))
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "操作权限确认".into());
    Some(RuntimeEvent::PermissionRequested {
        request_id,
        title,
        detail: extract_permission_detail(tc),
        options: parse_permission_options(params.and_then(|p| p.get("options"))),
    })
}

fn extract_permission_detail(tool_call: Option<&Value>) -> String {
    let Some(tc) = tool_call else {
        return String::new();
    };
    if let Some(raw) = tc.get("rawInput").filter(|v| !v.is_null()) {
        if let Some(text) = raw.as_str() {
            return text.into();
        }
        if let Ok(pretty) = serde_json::to_string_pretty(raw) {
            return pretty;
        }
    }
    str_field(tc, "kind")
}

fn parse_permission_options(raw: Option<&Value>) -> Vec<RuntimePermissionOption> {
    let Some(items) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let option_id = opt_str(item, "optionId").filter(|s| !s.is_empty())?;
            let label = opt_str(item, "name")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| option_id.clone());
            Some(RuntimePermissionOption {
                option_id,
                label,
                kind: str_field(item, "kind"),
            })
        })
        .collect()
}

fn non_null(obj: &Value, key: &str) -> Option<Value> {
    obj.get(key).filter(|v| !v.is_null()).cloned()
}

fn opt_str(obj: &Value, key: &str) -> Option<String> {
    obj.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn str_field(obj: &Value, key: &str) -> String {
    opt_str(obj, key).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{parse_sse_payload, ParsedMessage};
    use crate::types::{RuntimeEvent, RuntimePermissionOption};

    #[test]
    fn parses_text_and_thought_chunks() {
        let text_msg = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "s1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "你好" }
                }
            }
        })
        .to_string();
        let parsed = parse_sse_payload(&text_msg).unwrap();
        assert!(matches!(
            parsed,
            ParsedMessage::Event(RuntimeEvent::TextDelta { ref text }) if text == "你好"
        ));

        let thought_msg = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": { "type": "text", "text": "思考中" }
                }
            }
        })
        .to_string();
        let parsed_thought = parse_sse_payload(&thought_msg).unwrap();
        assert!(matches!(
            parsed_thought,
            ParsedMessage::Event(RuntimeEvent::ThoughtDelta { ref text }) if text == "思考中"
        ));
    }

    #[test]
    fn parses_tool_call() {
        let call_msg = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc-1",
                    "title": "Run shell",
                    "kind": "execute",
                    "status": "in_progress",
                    "rawInput": { "cmd": "ls" }
                }
            }
        })
        .to_string();
        match parse_sse_payload(&call_msg).unwrap() {
            ParsedMessage::Event(event) => assert_eq!(
                event,
                RuntimeEvent::ToolCall {
                    tool_call_id: "tc-1".to_string(),
                    title: "Run shell".to_string(),
                    kind: "execute".to_string(),
                    status: "in_progress".to_string(),
                    raw_input: Some(json!({ "cmd": "ls" })),
                }
            ),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn parses_tool_call_update_and_title() {
        let update_msg = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc-1",
                    "status": "completed",
                    "content": [{ "type": "text", "text": "done" }]
                }
            }
        })
        .to_string();
        match parse_sse_payload(&update_msg).unwrap() {
            ParsedMessage::Event(event) => assert_eq!(
                event,
                RuntimeEvent::ToolCallUpdate {
                    tool_call_id: "tc-1".to_string(),
                    title: None,
                    status: Some("completed".to_string()),
                    raw_output: Some(json!([{ "type": "text", "text": "done" }])),
                }
            ),
            other => panic!("unexpected: {other:?}"),
        }

        let title_msg = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "title": "代码重构任务"
                }
            }
        })
        .to_string();
        assert!(matches!(
            parse_sse_payload(&title_msg).unwrap(),
            ParsedMessage::Event(RuntimeEvent::TitleUpdated { ref title }) if title == "代码重构任务"
        ));
    }

    #[test]
    fn parses_permission_request_with_fallback_title() {
        let msg = json!({
            "jsonrpc": "2.0",
            "id": "perm-9",
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "kind": "execute",
                    "rawInput": "rm -rf /tmp/demo"
                },
                "options": [
                    { "optionId": "allow_once", "name": "允许一次", "kind": "allow_once" },
                    { "optionId": "reject_once", "name": "拒绝", "kind": "reject_once" }
                ]
            }
        })
        .to_string();
        match parse_sse_payload(&msg).unwrap() {
            ParsedMessage::Event(event) => assert_eq!(
                event,
                RuntimeEvent::PermissionRequested {
                    request_id: json!("perm-9"),
                    title: "操作权限确认".to_string(),
                    detail: "rm -rf /tmp/demo".to_string(),
                    options: vec![
                        RuntimePermissionOption {
                            option_id: "allow_once".to_string(),
                            label: "允许一次".to_string(),
                            kind: "allow_once".to_string(),
                        },
                        RuntimePermissionOption {
                            option_id: "reject_once".to_string(),
                            label: "拒绝".to_string(),
                            kind: "reject_once".to_string(),
                        },
                    ],
                }
            ),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn parses_jsonrpc_response_envelope() {
        let ok_msg = json!({
            "jsonrpc": "2.0",
            "id": 7,
            "result": { "stopReason": "end_turn" }
        })
        .to_string();
        match parse_sse_payload(&ok_msg).unwrap() {
            ParsedMessage::Response { id, outcome } => {
                assert_eq!(id, 7);
                assert_eq!(outcome.unwrap(), json!({ "stopReason": "end_turn" }));
            }
            other => panic!("unexpected: {other:?}"),
        }

        let err_msg = json!({
            "jsonrpc": "2.0",
            "id": 8,
            "error": { "code": -32000, "message": "执行失败" }
        })
        .to_string();
        match parse_sse_payload(&err_msg).unwrap() {
            ParsedMessage::Response { id, outcome } => {
                assert_eq!(id, 8);
                assert!(outcome.is_err());
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn ignores_empty_title_and_formats_json_permission_detail() {
        let blank_title = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "title": "   "
                }
            }
        })
        .to_string();
        assert!(matches!(
            parse_sse_payload(&blank_title).unwrap(),
            ParsedMessage::Ignored
        ));

        let perm_obj = json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "title": "修改文件",
                    "rawInput": { "file": "src/lib.rs" }
                },
                "options": []
            }
        })
        .to_string();
        match parse_sse_payload(&perm_obj).unwrap() {
            ParsedMessage::Event(RuntimeEvent::PermissionRequested {
                request_id,
                title,
                detail,
                options,
            }) => {
                assert_eq!(request_id, json!(5));
                assert_eq!(title, "修改文件");
                assert!(detail.contains("src/lib.rs"));
                assert!(options.is_empty());
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}
