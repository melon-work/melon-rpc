pub mod codec;
pub mod entity;
pub mod error;
pub mod frame;
pub mod message;
pub mod permission;

pub use codec::headers;
pub use codec::Codec;
pub use error::{ErrorCode, ProtocolError};
pub use frame::{Frame, FrameHeader, FrameMode};
pub use message::{JsonRpcError, Message, Notification, Request, Response};

/// melon 协议版本（统一版本模型 §5.1）
///
/// 取自本 crate 的版本号：`melon-protocol/Cargo.toml` 的 `[package] version` 是协议版本的
/// 唯一来源，本 crate 不继承 workspace 版本。兼容的协议变更升第三段，不兼容的升兼容位。
///
/// 经 authorize 握手的 `protocolVersion` 字段与 `sys/version` RPC 交换。
/// **只提示不裁决**（未公开的设计文档 §4.4）：两端各取「兼容位」比较，不同只在服务端日志记一条 warn，
/// 不断连、不拒绝注册、不削减功能；功能可用性由实际 RPC 结果决定（方法不存在返回 -32601）。
pub const PROTOCOL_VERSION: &str = env!("CARGO_PKG_VERSION");
