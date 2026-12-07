//! 错误模型（规范 §5）：调用结果的分类。

use serde_json::Value;

/// 终态帧里的 JSON-RPC error 对象。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("rpc error {code}: {message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

/// 调用没有收敛为结果。每个变体对应规范 §5 里除 `ok` 之外的一个 kind。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// `rpcError`：终态帧的 error，含框架错误与对端便利层生成的协议错误
    #[error("{0}")]
    Rpc(RpcError),
    /// `timeout`：本地等待超期
    #[error("call timeout")]
    Timeout,
    /// `cancelled`：终态是取消错误（-32800）
    #[error("cancelled")]
    Cancelled,
    /// `closed`：连接断开或关闭
    #[error("connection closed")]
    Closed,
    /// `decode`：终态载荷不是合法 Response，或 raw 命中但 Response id 与原请求不一致
    #[error("terminal payload is not a valid response: {0}")]
    Decode(String),
    /// `notReady`：发送前出站通道不可用
    #[error("transport unavailable")]
    NotReady,
    /// `invalidInput`：本地参数非法（非字符串 id、含冒号的 raw 等）
    #[error("invalid call parameter: {0}")]
    InvalidInput(String),
    /// `rawConflict`：raw 或 id 已在途
    #[error("raw or id already in flight")]
    RawConflict,
}

impl CallError {
    /// 规范 §5 的 kind 名，与向量的 `outcome` 取值一致
    pub fn kind(&self) -> &'static str {
        match self {
            CallError::Rpc(_) => "rpcError",
            CallError::Timeout => "timeout",
            CallError::Cancelled => "cancelled",
            CallError::Closed => "closed",
            CallError::Decode(_) => "decode",
            CallError::NotReady => "notReady",
            CallError::InvalidInput(_) => "invalidInput",
            CallError::RawConflict => "rawConflict",
        }
    }
}

/// 出站帧没能交给传输层。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    #[error("transport queue full")]
    Full,
    #[error("transport closed")]
    Closed,
}

/// 回复入站请求失败。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RespondError {
    /// 这个请求已经发过 final：终态恰好一次，第二帧被拦截（规范 RE-2）
    #[error("final already sent for this request")]
    AlreadyFinal,
    #[error(transparent)]
    Send(#[from] SendError),
}
