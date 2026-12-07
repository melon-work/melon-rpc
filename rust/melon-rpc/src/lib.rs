//! melon-rpc：melon 协议的统一 RPC 核心（Rust）。
//!
//! 行为契约见 `未公开的设计文档`。本 crate 是该契约在 Rust 侧的实现，
//! 与 TS 的 `@melon-work/rpc` 同构，两端跑同一份测试向量（`test-tools/rpc-vectors/`）。
//!
//! 核心零 IO（规范 §4）：[`RpcEndpoint`] 是一个纯状态机——出站帧全部经 [`Transport`] 交给
//! 适配层，入站帧由适配层调用 [`RpcEndpoint::on_frame`] 投递。一个端点同时具备调用侧与
//! 响应侧。直接依赖只有 melon-protocol 与无 IO 的基础库（规范 A12），外部插件可以放心引入。
//!
//! 接入方式：
//!
//! - Host：[`HostTransport`] 包住任意 Transport，出站帧的 Source 在出口无条件写成 `#host`；
//!   内侧再叠 [`NullParamsTransport`]，保住迁移前 `"params":null` 的请求字节；
//! - 内部插件：[`ChannelTransport`]，接上已有的 Frame 通道；
//! - stdio 外部插件：[`plugin::PluginRpc`]，在 [`ChannelTransport`] 之上补上插件家族共用的
//!   调用约定（字符串错误映射、0 表示不限时、测试接缝）与收帧循环模板；
//! - 自带连接的客户端：实现 [`Transport`]，连接、重连等策略留在适配层。

mod caller;
mod endpoint;
mod error;
mod jsonrpc;
pub mod plugin;
mod payload;
mod responder;
mod transport;

pub use caller::{CallFuture, CallOutput, CallRequest, CallResult, CallStream, ProgressEvent, StreamEvent};
pub use endpoint::{log_unmatched, Inbound, RpcConfig, RpcEndpoint};
pub use error::{CallError, RespondError, RpcError, SendError};
pub use payload::Payload;
pub use responder::{HeartbeatHandle, IncomingNotification, IncomingRequest};
pub use transport::{
    BoxSendFuture, ChannelTransport, HostTransport, NullParamsTransport, Transport, HOST_SOURCE,
};

pub use melon_protocol::{Frame, FrameHeader, FrameMode};
