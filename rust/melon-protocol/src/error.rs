use thiserror::Error;

/// JSON-RPC 2.0 及框架层错误码
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum ErrorCode {
    ParseError = -32700,
    InvalidRequest = -32600,
    MethodNotFound = -32601,
    InvalidParams = -32602,
    InternalError = -32603,
    TargetNotFound = -32001,
    TargetNotActive = -32002,
    PermissionDenied = -32003,
    Timeout = -32004,
    TargetBusy = -32010,
    CallerNotIdentified = -32030,
    NotAuthorized = -32040,
    /// 路由空闲过期（未公开的设计文档 §3.4）：无 heartbeat/progress/final 超过空闲 TTL，
    /// cleanup 逐出条目时向 caller 发送的 Router 生成终态错误（按 raw Route-Id 关联）
    RouteExpired = -32005,
    /// 同源重复注册（未公开的设计文档 §2.4）：(target, 组装id) 已存在时拒绝注册——
    /// 防 id 生成 bug 串线，覆盖语义从静默变显式
    RouteIdConflict = -32006,
}

impl ErrorCode {
    /// 获取错误码的 i64 值
    pub fn value(self) -> i64 {
        self as i64
    }
}

/// 协议层错误类型
#[derive(Debug, Error, Clone, PartialEq)]
pub enum ProtocolError {
    #[error("parse error: {0}")]
    Parse(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("codec error: {0}")]
    Codec(String),
    #[error("IO error: {0}")]
    Io(String),
}

impl From<std::io::Error> for ProtocolError {
    fn from(err: std::io::Error) -> Self {
        ProtocolError::Io(err.to_string())
    }
}
