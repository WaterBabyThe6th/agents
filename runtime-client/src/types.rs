use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub base_url: String,
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpHeader {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpHttpServer {
    pub name: String,
    pub url: String,
    pub headers: Vec<McpHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenSessionRequest {
    pub agent: String,
    pub cwd: String,
    pub mcp_servers: Vec<McpHttpServer>,
    pub system_prompt: Option<String>,
    pub mode: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeModelOption {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeModeOption {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeEffortOption {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMeta {
    pub models: Vec<RuntimeModelOption>,
    pub modes: Vec<RuntimeModeOption>,
    pub efforts: Vec<RuntimeEffortOption>,
    pub current_model: Option<String>,
    pub current_mode: Option<String>,
    pub current_effort: Option<String>,
    pub model_config_id: Option<String>,
    pub effort_config_id: Option<String>,
}

impl SessionMeta {
    pub fn resolve_mode_id(&self, candidates: &[&str]) -> Option<String> {
        let mut iter = candidates
            .iter()
            .map(|c| c.trim())
            .filter(|c| !c.is_empty());
        if self.modes.is_empty() {
            return iter.next().map(str::to_owned);
        }
        iter.find_map(|c| {
            self.modes
                .iter()
                .find(|m| m.id.eq_ignore_ascii_case(c))
                .map(|m| m.id.clone())
        })
    }

    pub fn resolve_effort_id(&self, requested: &str) -> Option<String> {
        let req = requested.trim();
        if req.is_empty() {
            return None;
        }
        if self.efforts.is_empty() {
            return Some(req.to_owned());
        }
        let find = |k: &str| {
            self.efforts
                .iter()
                .find(|e| e.id.eq_ignore_ascii_case(k))
                .map(|e| e.id.clone())
        };
        let high = matches!(req.to_ascii_lowercase().as_str(), "xhigh" | "max");
        find(req).or_else(|| high.then(|| find("high")).flatten())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInfo {
    pub id: String,
    #[serde(default)]
    pub installed: bool,
    #[serde(default)]
    pub credentials_available: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimePermissionOption {
    pub option_id: String,
    pub label: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeEvent {
    TextDelta {
        text: String,
    },
    ThoughtDelta {
        text: String,
    },
    ToolCall {
        tool_call_id: String,
        title: String,
        kind: String,
        status: String,
        raw_input: Option<Value>,
    },
    ToolCallUpdate {
        tool_call_id: String,
        title: Option<String>,
        status: Option<String>,
        raw_output: Option<Value>,
    },
    TitleUpdated {
        title: String,
    },
    PermissionRequested {
        request_id: Value,
        title: String,
        detail: String,
        options: Vec<RuntimePermissionOption>,
    },
    TurnCompleted {
        stop_reason: String,
    },
    Error {
        message: String,
    },
}
