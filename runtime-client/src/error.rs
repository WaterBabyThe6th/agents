use thiserror::Error;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("运行时配置无效：{0}")]
    InvalidConfig(String),
    #[error("请求运行时服务失败：{0}")]
    Transport(#[from] reqwest::Error),
    #[error("运行时服务返回异常状态码 {status}：{body}")]
    HttpStatus { status: u16, body: String },
    #[error("解析运行时响应失败：{0}")]
    Decode(String),
    #[error("运行时协议错误：{0}")]
    Protocol(String),
    #[error("运行时 RPC 调用失败（错误码 {code}）：{message}")]
    Rpc { code: i64, message: String },
    #[error("运行时事件流已关闭")]
    StreamClosed,
}
