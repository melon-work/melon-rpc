use serde_json::Value;
use thiserror::Error;

/// 客户端层错误（连接不可用 / 已关闭等）
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("connection not ready")]
    NotReady,
    #[error("connection closed")]
    ConnectionClosed,
    #[error("client closed")]
    Closed,
    #[error("{0}")]
    Rpc(#[from] RpcError),
    /// 传输层失败（连接不可达 / 超时 / 中途断开），消息含上下文。
    /// fetch_salt 等一次性短连接操作使用
    #[error("transport error: {0}")]
    Transport(String),
    /// 协议形态错误（服务端响应缺字段等非预期行为）
    #[error("protocol error: {0}")]
    Protocol(String),
    /// 单次调用等待超时（ClientConfig.call_timeout，缺省 30s；None 可关闭）。
    /// 防护无 raw 调用在错误帧不可关联/丢失时永久挂起（未公开的设计文档 §3.1.3 配套）
    #[error("call timeout")]
    CallTimeout,
}

/// JSON-RPC 错误响应
#[derive(Debug, Clone, Error)]
#[error("rpc error {code}: {message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    pub fn connection_closed() -> Self {
        Self {
            code: -32000,
            message: "Connection closed".into(),
            data: None,
        }
    }
}
