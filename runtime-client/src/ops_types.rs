use crate::error::RuntimeError;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessRunOutput {
    pub exit_code: i32,
    pub timed_out: bool,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeProcessInfo {
    pub id: String,
    pub status: String,
    #[serde(default)]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeProcessLog {
    pub sequence: u64,
    pub stream: String,
    pub text: String,
}

pub(crate) fn parse_process_run_output(body: &str) -> Result<ProcessRunOutput, RuntimeError> {
    let p: WireRunResp =
        serde_json::from_str(body).map_err(|e| RuntimeError::Decode(e.to_string()))?;
    Ok(ProcessRunOutput {
        exit_code: p.exit_code.unwrap_or(-1),
        timed_out: p.timed_out,
        stdout: p.stdout,
        stderr: p.stderr,
    })
}

pub(crate) fn parse_process_logs(body: &str) -> Result<Vec<RuntimeProcessLog>, RuntimeError> {
    let p: WireLogs =
        serde_json::from_str(body).map_err(|e| RuntimeError::Decode(e.to_string()))?;
    let entries = match p {
        WireLogs::Wrapped { entries } | WireLogs::Bare(entries) => entries,
    };
    entries
        .into_iter()
        .map(|e| {
            let b64 = e
                .encoding
                .as_deref()
                .is_some_and(|x| x.eq_ignore_ascii_case("base64"));
            let text = if b64 {
                let raw = STANDARD
                    .decode(e.data.as_bytes())
                    .map_err(|err| RuntimeError::Decode(err.to_string()))?;
                String::from_utf8_lossy(&raw).into_owned()
            } else {
                e.data
            };
            Ok(RuntimeProcessLog {
                sequence: e.sequence,
                stream: e.stream,
                text,
            })
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", default)]
#[derive(Default)]
struct WireRunResp {
    exit_code: Option<i32>,
    timed_out: bool,
    stdout: String,
    stderr: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct WireLog {
    sequence: u64,
    stream: String,
    data: String,
    encoding: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WireLogs {
    Wrapped { entries: Vec<WireLog> },
    Bare(Vec<WireLog>),
}
