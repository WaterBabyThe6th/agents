use serde_json::Value;

use crate::types::{RuntimeEffortOption, RuntimeModeOption, RuntimeModelOption, SessionMeta};

type OptGroup<T> = (Vec<T>, Option<String>, Option<String>);

pub(crate) fn parse_session_meta(result: &Value) -> SessionMeta {
    let (cfg_models, cfg_cur, model_config_id) = parse_config_models(result);
    let (efforts, current_effort, effort_config_id) = parse_config_efforts(result);
    let (legacy_models, legacy_cur) = parse_legacy_models(result);
    let (modes, current_mode) = parse_modes(result);
    SessionMeta {
        models: if cfg_models.is_empty() {
            legacy_models
        } else {
            cfg_models
        },
        modes,
        efforts,
        current_model: cfg_cur.or(legacy_cur),
        current_mode,
        current_effort,
        model_config_id,
        effort_config_id,
    }
}

pub(crate) fn merge_config_options(meta: &mut SessionMeta, result: &Value) {
    if result
        .get("configOptions")
        .and_then(Value::as_array)
        .is_none()
    {
        return;
    }
    let (efforts, cur_eff, eff_cid) = parse_config_efforts(result);
    if !efforts.is_empty() || eff_cid.is_some() {
        (meta.efforts, meta.current_effort, meta.effort_config_id) = (efforts, cur_eff, eff_cid);
    }
    let (models, cur_m, m_cid) = parse_config_models(result);
    if !models.is_empty() {
        meta.models = models;
    }
    if cur_m.is_some() {
        meta.current_model = cur_m;
    }
    if m_cid.is_some() {
        meta.model_config_id = m_cid;
    }
}

fn find_cfg<'a>(result: &'a Value, cat: &str, ids: &[&str]) -> Option<&'a Value> {
    let items = result.get("configOptions").and_then(Value::as_array)?;
    items
        .iter()
        .find(|i| {
            i.get("id")
                .and_then(Value::as_str)
                .is_some_and(|v| ids.contains(&v))
        })
        .or_else(|| {
            items
                .iter()
                .find(|i| i.get("category").and_then(Value::as_str) == Some(cat))
        })
}

fn parse_config_models(result: &Value) -> OptGroup<RuntimeModelOption> {
    let Some(e) = find_cfg(result, "model", &["model"]) else {
        return Default::default();
    };
    (
        parse_config_model_options(e.get("options")),
        non_empty_str(e, "currentValue"),
        non_empty_str(e, "id"),
    )
}

fn parse_config_efforts(result: &Value) -> OptGroup<RuntimeEffortOption> {
    let ids = [
        "thought_level",
        "reasoning_effort",
        "effort",
        "thinking_level",
    ];
    let Some(e) = find_cfg(result, "thought_level", &ids) else {
        return Default::default();
    };
    let efforts = parse_config_model_options(e.get("options"))
        .into_iter()
        .map(|o| RuntimeEffortOption {
            id: o.id,
            name: o.name,
        })
        .collect();
    (
        efforts,
        non_empty_str(e, "currentValue"),
        non_empty_str(e, "id"),
    )
}

fn parse_config_model_options(raw: Option<&Value>) -> Vec<RuntimeModelOption> {
    let Some(items) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        if let Some(opt) = parse_model_item(item, "value") {
            out.push(opt);
        } else if let Some(sub) = item.get("options").and_then(Value::as_array) {
            out.extend(sub.iter().filter_map(|s| parse_model_item(s, "value")));
        }
    }
    out
}

fn parse_named_list(
    result: &Value,
    group_key: &str,
    list_key: &str,
    id_key: &str,
    cur_key: &str,
) -> (Vec<RuntimeModelOption>, Option<String>) {
    let Some(obj) = result.get(group_key) else {
        return (Vec::new(), None);
    };
    let items = obj
        .get(list_key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|i| parse_model_item(i, id_key))
                .collect()
        })
        .unwrap_or_default();
    (items, non_empty_str(obj, cur_key))
}

fn parse_legacy_models(result: &Value) -> (Vec<RuntimeModelOption>, Option<String>) {
    parse_named_list(
        result,
        "models",
        "availableModels",
        "modelId",
        "currentModelId",
    )
}

fn parse_modes(result: &Value) -> (Vec<RuntimeModeOption>, Option<String>) {
    let (items, cur) = parse_named_list(result, "modes", "availableModes", "id", "currentModeId");
    let modes = items
        .into_iter()
        .map(|m| RuntimeModeOption {
            id: m.id,
            name: m.name,
            description: m.description,
        })
        .collect();
    (modes, cur)
}

fn parse_model_item(item: &Value, id_key: &str) -> Option<RuntimeModelOption> {
    let id = non_empty_str(item, id_key)?;
    let name = non_empty_str(item, "name").unwrap_or_else(|| id.clone());
    Some(RuntimeModelOption {
        id,
        name,
        description: non_empty_str(item, "description"),
    })
}

fn non_empty_str(obj: &Value, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::parse_session_meta;
    use crate::types::{RuntimeEffortOption, RuntimeModeOption, RuntimeModelOption, SessionMeta};

    #[test]
    fn parses_config_options_models_and_modes() {
        let payload = json!({
            "sessionId": "s-1",
            "configOptions": [
                {
                    "id": "reasoning_effort",
                    "category": "thought_level",
                    "currentValue": "medium",
                    "options": [{ "value": "medium", "name": "Medium" }]
                },
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gpt-5.4",
                    "options": [
                        { "value": "gpt-5.4", "name": "GPT-5.4", "description": "Flagship" },
                        { "value": "gpt-5.4-mini", "name": "" }
                    ]
                }
            ],
            "modes": {
                "currentModeId": "read-only",
                "availableModes": [
                    { "id": "read-only", "name": "Read Only", "description": "Safe" },
                    { "id": "agent-full-access", "name": "Full Access" }
                ]
            }
        });
        let meta = parse_session_meta(&payload);
        assert_eq!(meta.models.len(), 2);
        assert_eq!(meta.models[0].id, "gpt-5.4");
        assert_eq!(meta.models[0].description.as_deref(), Some("Flagship"));
        assert_eq!(meta.models[1].name, "gpt-5.4-mini");
        assert_eq!(meta.modes.len(), 2);
        assert_eq!(meta.modes[0].id, "read-only");
        assert_eq!(
            meta.efforts,
            vec![RuntimeEffortOption {
                id: "medium".into(),
                name: "Medium".into()
            }]
        );
        assert_eq!(meta.current_model.as_deref(), Some("gpt-5.4"));
        assert_eq!(meta.current_mode.as_deref(), Some("read-only"));
        assert_eq!(meta.current_effort.as_deref(), Some("medium"));
        assert_eq!(meta.model_config_id.as_deref(), Some("model"));
        assert_eq!(meta.effort_config_id.as_deref(), Some("reasoning_effort"));
    }

    #[test]
    fn falls_back_to_legacy_models_block() {
        let payload = json!({
            "sessionId": "s-2",
            "models": {
                "currentModelId": "o3",
                "availableModels": [
                    { "modelId": "o3", "name": "o3", "description": "Reasoning" }
                ]
            }
        });
        let meta = parse_session_meta(&payload);
        assert_eq!(meta.current_model.as_deref(), Some("o3"));
        assert_eq!(meta.model_config_id, None);
        assert_eq!(
            meta.models,
            vec![RuntimeModelOption {
                id: "o3".to_string(),
                name: "o3".to_string(),
                description: Some("Reasoning".to_string()),
            }]
        );
        assert!(meta.modes.is_empty());
        assert_eq!(meta.current_mode, None);
    }

    #[test]
    fn matches_config_option_by_category_when_id_differs() {
        let payload = json!({
            "configOptions": [
                {
                    "id": "primary_model",
                    "category": "model",
                    "currentValue": "claude-sonnet",
                    "options": [
                        { "value": "claude-sonnet", "name": "Claude Sonnet" }
                    ]
                }
            ]
        });
        let meta = parse_session_meta(&payload);
        assert_eq!(meta.current_model.as_deref(), Some("claude-sonnet"));
        assert_eq!(meta.model_config_id.as_deref(), Some("primary_model"));
        assert_eq!(meta.models.len(), 1);
        assert_eq!(meta.models[0].id, "claude-sonnet");
    }

    #[test]
    fn resolves_mode_id_case_insensitively_and_falls_back_when_modes_empty() {
        let with_modes = SessionMeta {
            modes: vec![
                RuntimeModeOption {
                    id: "read-only".to_string(),
                    name: "Read Only".to_string(),
                    description: None,
                },
                RuntimeModeOption {
                    id: "bypassPermissions".to_string(),
                    name: "Bypass".to_string(),
                    description: None,
                },
            ],
            ..SessionMeta::default()
        };
        assert_eq!(
            with_modes
                .resolve_mode_id(&["agent-full-access", "BYPASSPERMISSIONS"])
                .as_deref(),
            Some("bypassPermissions")
        );
        assert_eq!(
            with_modes.resolve_mode_id(&["agent-full-access", "yolo"]),
            None
        );

        let empty_modes = SessionMeta::default();
        assert_eq!(
            empty_modes
                .resolve_mode_id(&["  ", "agent-full-access", "bypassPermissions"])
                .as_deref(),
            Some("agent-full-access")
        );
        assert_eq!(empty_modes.resolve_mode_id(&[]), None);
    }
}
