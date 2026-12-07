//! stdio 外部插件的适配（规范 §4 的 D 行）。
//!
//! 11 份外部插件原来是同一份手写 `rpc.rs` 的拷贝：
//! `call_plugin_rpc(state, target, method, params, timeout_secs) -> Result<Value, String>`。
//! 本模块把它收成一处；各插件的 `rpc.rs` 只剩一行转发，公开签名不变。
//!
//! - 调用侧：错误字符串与迁移前逐字一致（规范 D4：迁移期保留既有错误类型与超时映射）；
//! - 出站：包住插件已有的写端通道（[`ChannelTransport`]），请求帧的 id 与 raw 同值；
//! - 入站：收帧循环把每一帧先交给 [`RpcEndpoint::on_frame`]，再按 [`Inbound`] 分发。
//!
//! # 收帧循环模板
//!
//! ```text
//! while let Some(frame) = reader.next().await {
//!     match state.rpc.on_frame(frame).await {
//!         Inbound::Request(ctx)        => spawn：处理完 ctx.respond(..) 或 ctx.respond_error(..)，恰好一次
//!         Inbound::Notification(n)     => 读循环内串行处理（保序）
//!         Inbound::CancelRequested(id) => 业务自己决定如何中止在途请求
//!         Inbound::Consumed            => 已投递给在途调用，或按规则忽略
//!         Inbound::Unmatched(frame)    => 记日志后丢弃
//!     }
//! }
//! state.rpc.on_disconnected();
//! ```
//!
//! cancel 帧的 body 按契约是常量（规范 CA-1），核心只交付 Route-Id。「中止哪个在途任务」是
//! 插件自己的关联，在 `CancelRequested` 分支里做（water-agent 按任务路由表反查会话）。
//! 未命中任何在途请求的 cancel 以 `Unmatched` 交回，通常直接丢弃。

use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use melon_protocol::Frame;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::caller::CallRequest;
use crate::endpoint::RpcEndpoint;
#[cfg(feature = "test-support")]
use crate::endpoint::Inbound;
use crate::error::{CallError, SendError};
use crate::jsonrpc::CANCELLED_CODE;
use crate::transport::{ChannelTransport, Transport};

/// stdio 外部插件的 RPC 入口：一个端点，加上插件家族共用的调用约定。
pub struct PluginRpc {
    endpoint: RpcEndpoint,
    id_prefix: String,
}

impl PluginRpc {
    /// 包住插件已有的写端通道。`id_prefix` 是各插件自己的调用 id 前缀（如 `wtool`、`wa`）。
    pub fn new(tx: mpsc::Sender<Frame>, id_prefix: impl Into<String>) -> Self {
        Self::with_transport(Arc::new(ChannelTransport::new(tx)), id_prefix)
    }

    /// 自带出站通道的构造：向量与单元测试用假传输经这里跑适配器。
    pub fn with_transport(transport: Arc<dyn Transport>, id_prefix: impl Into<String>) -> Self {
        Self {
            endpoint: RpcEndpoint::new(transport, Default::default()),
            id_prefix: id_prefix.into(),
        }
    }

    /// 取出端点本身（向量 runner 用）。
    pub fn into_endpoint(self) -> RpcEndpoint {
        self.endpoint
    }

    /// 构造调用请求：id 与 raw 同值，形如 `{id_prefix}-{uuid}`。
    /// `timeout_secs == 0` 表示不限时（规范 TO-1）：各插件把 0 当「不限」的旧约定
    /// 在这里成为显式选项，不再依赖调用方自己分支。
    pub fn request(
        &self,
        target: &str,
        method: &str,
        params: Value,
        timeout_secs: u64,
    ) -> CallRequest {
        let id = format!("{}-{}", self.id_prefix, uuid::Uuid::new_v4());
        CallRequest {
            target: target.to_string(),
            method: method.to_string(),
            params,
            raw: Some(id.clone()),
            id,
            timeout: if timeout_secs == 0 {
                None
            } else {
                Some(Duration::from_secs(timeout_secs))
            },
            binary: None,
        }
    }

    /// 各插件现有的调用入口。成功给出 `result`；失败给出字符串，见 [`call_error_string`]。
    pub async fn call(
        &self,
        target: &str,
        method: &str,
        params: Value,
        timeout_secs: u64,
    ) -> Result<Value, String> {
        let request = self.request(target, method, params, timeout_secs);
        let future = self
            .endpoint
            .call_with(request)
            .map_err(|error| error.to_string())?;
        match future.await {
            Ok(output) => Ok(output.result),
            Err(error) => Err(call_error_string(&error, target)),
        }
    }

    /// 发通知：`Mode: notify`、无 id、不登记 pending（规范 NO-1）。
    pub async fn notify(&self, target: &str, method: &str, params: Value) -> Result<(), SendError> {
        self.endpoint.notify(target, method, params).await
    }
}

impl Deref for PluginRpc {
    type Target = RpcEndpoint;

    fn deref(&self) -> &RpcEndpoint {
        &self.endpoint
    }
}

/// 调用失败映射成插件家族的字符串错误（规范 §5：适配层负责映射成各接入现有的错误类型）。
///
/// - `rpcError`   → `"{code}: {message}"`（与迁移前一致，data 仍然丢弃）
/// - `timeout`    → `"call timeout"`
/// - `closed`     → `"call channel closed"`
/// - `notReady`   → `"send to {target} failed"`
/// - `cancelled`  → `"-32800: cancelled"`
/// - `decode`     → `"invalid response: {detail}"`：本地解码失败不伪装成对端错误码（规范 D9）
/// - 本地参数错误 → 核心的文案
pub fn call_error_string(error: &CallError, target: &str) -> String {
    match error {
        CallError::Rpc(error) => format!("{}: {}", error.code, error.message),
        CallError::Timeout => "call timeout".to_string(),
        CallError::Closed => "call channel closed".to_string(),
        CallError::NotReady => format!("send to {target} failed"),
        CallError::Cancelled => format!("{CANCELLED_CODE}: cancelled"),
        CallError::Decode(detail) => format!("invalid response: {detail}"),
        CallError::InvalidInput(_) | CallError::RawConflict => error.to_string(),
    }
}

// ── 测试接缝（feature = "test-support"）──

impl PluginRpc {
    /// 测试接缝：替对端给 `id` 对应的调用回执，返回是否命中在途调用（false 等价于
    /// 旧接缝里往已释放的 oneshot 发送）。
    ///
    /// 插件测试原先直接往挂起表里塞 `Result<Value, String>`。挂起表没有了以后：
    ///
    /// - `Ok` 与对端的错误走真实的收帧路径。`Err` 的字符串按调用侧的错误格式
    ///   `"{code}: {message}"` 还原成 JSON-RPC error；不符合该格式的字符串按 code = -32000
    ///   回，调用方拿回 `"-32000: {原字符串}"`。
    /// - 超时、断连、发送失败是本地条件，线上没有对应的帧：字符串恰好是这三个之一时
    ///   直接以对应的本地失败收敛，调用方原样拿回，不发 cancel（与旧接缝等价）。
    #[cfg(feature = "test-support")]
    pub async fn reply_for_test(&self, id: &str, result: Result<Value, String>) -> bool {
        if let Err(text) = &result {
            if let Some(error) = local_error(text) {
                return self.endpoint.fail_call_for_test(id, error);
            }
        }
        matches!(
            self.endpoint.on_frame(reply_frame(id, result)).await,
            Inbound::Consumed
        )
    }
}

/// 测试接缝用的终态帧：Route-Id 与 id 同值、`Mode: final`。
#[cfg(feature = "test-support")]
pub fn reply_frame(id: &str, result: Result<Value, String>) -> Frame {
    use melon_protocol::{FrameMode, Message};

    let message = match result {
        Ok(value) => Message::response_ok(Value::String(id.to_string()), value),
        Err(text) => match parse_error_string(&text) {
            Some((code, message)) => Message::response_err(Value::String(id.to_string()), code, message),
            None => Message::response_err(Value::String(id.to_string()), -32000, text),
        },
    };
    let mut frame = Frame::with_route_id(id, message.to_bytes());
    frame.header.mode = Some(FrameMode::Final);
    frame
}

/// 把 `"{code}: {message}"` 拆回 (code, message)。
#[cfg(feature = "test-support")]
fn parse_error_string(text: &str) -> Option<(i64, String)> {
    let (code, message) = text.split_once(": ")?;
    Some((code.parse().ok()?, message.to_string()))
}

/// [`call_error_string`] 的逆映射里能由字符串唯一确定的本地失败。
#[cfg(feature = "test-support")]
fn local_error(text: &str) -> Option<CallError> {
    match text {
        "call timeout" => Some(CallError::Timeout),
        "call channel closed" => Some(CallError::Closed),
        other if other.starts_with("send to ") && other.ends_with(" failed") => {
            Some(CallError::NotReady)
        }
        _ => None,
    }
}
