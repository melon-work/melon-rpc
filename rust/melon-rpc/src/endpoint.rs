//! 端点：把调用侧与响应侧接在一起，并做入站分诊（规范 §2.4）。
//!
//! 一个端点就是接入 Router 的一个通信主体（插件、客户端或 Host）。核心零 IO：
//! 出站帧经 [`Transport`]，入站帧由适配层调用 [`RpcEndpoint::on_frame`]。

use std::sync::Arc;
use std::time::Duration;

use melon_protocol::{Frame, FrameHeader, FrameMode};
use serde_json::Value;

use crate::caller::{CallFuture, CallRequest, CallResult, CallStream, Caller};
use crate::error::{CallError, SendError};
use crate::jsonrpc;
use crate::payload::Payload;
use crate::responder::{
    response_frame, IncomingNotification, IncomingRequest, Responder, HEARTBEAT_INTERVAL,
};
use crate::transport::Transport;

/// 端点配置。
pub struct RpcConfig {
    /// `request()` 给普通调用的缺省超时。核心不内置缺省（规范 TO-1）：None 表示不限时。
    pub default_call_timeout: Option<Duration>,
    /// 响应侧心跳间隔（规范 RE-7）
    pub heartbeat_interval: Duration,
    /// raw Route-Id 生成器，必须产出不含 `:` 的唯一值（规范 ID-3、ID-4）
    pub raw_id_generator: Arc<dyn Fn() -> String + Send + Sync>,
    /// JSON-RPC id 生成器，必须产出唯一的字符串（规范 ID-5）
    pub jsonrpc_id_generator: Arc<dyn Fn() -> String + Send + Sync>,
    /// 是否启用 JSON-RPC 响应侧便利层（规范 RE-10）。默认开启（`true`）。
    ///
    /// 关闭后 [`RpcEndpoint::on_frame`] 仅运行调用侧分诊：跳过入站请求上下文查找（`cancel`）
    /// 与 `deliver_inbound`，不产出 [`Inbound::Request`] / [`Inbound::Notification`] /
    /// [`Inbound::CancelRequested`]，不发送任何 `-32700` / `-32600` 协议错误应答；凡调用侧未
    /// 消费的帧（无论是否带 Route-Id、何种 Mode、何种 body）一律以 [`Inbound::Unmatched`]
    /// 原帧交回（`extensions` / `mode` / `target` / `binary` 全部保留）。未命中 Route-Id 终态的
    /// 日志也由 WARN 降为 DEBUG，避免 `raw_frame_mode` 隧道转发刷屏。
    pub responder_convenience: bool,
}

impl Default for RpcConfig {
    fn default() -> Self {
        Self {
            default_call_timeout: None,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            raw_id_generator: Arc::new(|| uuid::Uuid::new_v4().to_string()),
            jsonrpc_id_generator: Arc::new(|| uuid::Uuid::new_v4().to_string()),
            responder_convenience: true,
        }
    }
}

impl RpcConfig {
    /// 设定普通调用的缺省超时；None 表示不限时。
    pub fn with_default_call_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.default_call_timeout = timeout;
        self
    }

    /// 设定 raw Route-Id 生成器（规范 ID-3、ID-4）：必须产出不含 `:` 的唯一值。
    /// 适配层用它保住迁移前的 raw 形态（如 `info-{uuid}`），向量与测试用它注入确定性取值。
    pub fn with_raw_id_generator(
        mut self,
        generator: impl Fn() -> String + Send + Sync + 'static,
    ) -> Self {
        self.raw_id_generator = Arc::new(generator);
        self
    }

    /// 设定 JSON-RPC id 生成器（规范 ID-5）：必须产出唯一的字符串。
    /// 适配层用它保住迁移前的 id 形态；只作用于 [`RpcEndpoint::request`]，
    /// 直接构造 [`CallRequest`] 的调用方自带 id。
    pub fn with_jsonrpc_id_generator(
        mut self,
        generator: impl Fn() -> String + Send + Sync + 'static,
    ) -> Self {
        self.jsonrpc_id_generator = Arc::new(generator);
        self
    }

    /// 开关 JSON-RPC 响应侧便利层（规范 RE-10）。默认开启；`raw_frame_mode` 与原始帧接入应关闭。
    pub fn with_responder_convenience(mut self, enabled: bool) -> Self {
        self.responder_convenience = enabled;
        self
    }
}

struct Inner {
    config: RpcConfig,
    caller: Arc<Caller>,
    responder: Arc<Responder>,
}

/// 一个端点同时具备调用侧与响应侧。
pub struct RpcEndpoint {
    inner: Arc<Inner>,
}

/// 入站帧经分诊后交给适配层的结果。
#[derive(Debug)]
pub enum Inbound {
    /// 帧已被处理：投递给了某个在途调用，或按规则被忽略
    Consumed,
    /// 入站请求：业务处理完后必须回复恰好一次
    Request(IncomingRequest),
    /// 入站通知：不得回复
    Notification(IncomingNotification),
    /// 针对在途入站请求的 cancel 意图，携带它的 Route-Id（规范 RE-5）
    CancelRequested(String),
    /// 未命中任何在途调用、也不是可交付的入站消息。适配层决定丢弃还是透传——
    /// 隧道中继需要后者（规范 §4 的未命中帧出口）
    Unmatched(Frame),
}

impl RpcEndpoint {
    pub fn new(transport: Arc<dyn Transport>, config: RpcConfig) -> Self {
        let caller = Arc::new(Caller::new(transport.clone()));
        let responder = Arc::new(Responder::new(transport, config.heartbeat_interval));
        Self {
            inner: Arc::new(Inner {
                config,
                caller,
                responder,
            }),
        }
    }

    pub fn config(&self) -> &RpcConfig {
        &self.inner.config
    }

    // ── 调用侧 ──

    /// 构造一个调用请求：带缺省超时，自动生成字符串 id 与 raw（规范 ID-1、ID-5）。
    pub fn request(&self, target: &str, method: &str, params: Value) -> CallRequest {
        CallRequest {
            target: target.to_string(),
            method: method.to_string(),
            params,
            id: (self.inner.config.jsonrpc_id_generator)(),
            raw: Some((self.inner.config.raw_id_generator)()),
            timeout: self.inner.config.default_call_timeout,
            binary: None,
        }
    }

    /// 普通调用的便利入口：等终态，忽略 progress（规范 §2.9 的最小实现）。
    pub async fn call(&self, target: &str, method: &str, params: Value) -> CallResult {
        match self.call_with(self.request(target, method, params)) {
            Ok(future) => future.await,
            Err(error) => Err(error),
        }
    }

    /// 普通调用。本地校验或登记失败（`invalidInput`、`rawConflict`）立即返回。
    pub fn call_with(&self, request: CallRequest) -> Result<CallFuture, CallError> {
        CallFuture::start(&self.inner.caller, request)
    }

    /// 流式调用：经 [`CallStream::next`] 依次取 progress 与终态。
    pub fn call_streaming(&self, request: CallRequest) -> Result<CallStream, CallError> {
        CallStream::start(&self.inner.caller, request)
    }

    /// 显式取消一个在途调用：发取消意图，继续等终态（规范 D1）。
    /// 返回 false 表示没有这个在途调用，或 cancel 已经发过。
    pub fn cancel(&self, raw: &str) -> bool {
        self.inner.caller.cancel(raw)
    }

    /// 发通知：`Mode: notify`、无 id、不登记 pending（规范 NO-1）。
    pub async fn notify(&self, target: &str, method: &str, params: Value) -> Result<(), SendError> {
        self.notify_binary(target, method, params, None).await
    }

    /// 发通知：`Mode: notify`、无 id、不登记 pending（规范 NO-1）。binary 独立保留。
    pub async fn notify_binary(
        &self,
        target: &str,
        method: &str,
        params: Value,
        binary: Option<bytes::Bytes>,
    ) -> Result<(), SendError> {
        let body = jsonrpc::serialize_notification(method, &params);
        self.send_payload(target, body, binary, FrameMode::Notify)
            .await
    }

    /// 发通知，载荷任意。
    pub async fn notify_payload(&self, target: &str, payload: Payload) -> Result<(), SendError> {
        self.send_payload(
            target,
            payload.body.to_vec(),
            payload.binary,
            FrameMode::Notify,
        )
        .await
    }

    async fn send_payload(
        &self,
        target: &str,
        body: Vec<u8>,
        binary: Option<bytes::Bytes>,
        mode: FrameMode,
    ) -> Result<(), SendError> {
        let frame = Frame {
            header: FrameHeader {
                content_length: body.len() as u64,
                target: Some(target.to_string()),
                source: None,
                route_id: None,
                mode: Some(mode),
                extensions: Vec::new(),
            },
            body,
            binary,
        };
        self.send_frame(frame).await
    }

    // ── 响应侧的原始帧接口：不做 JSON-RPC 校验，也不做终态恰好一次的记账 ──

    /// 以任意载荷回 final（规范 RE-3 的原始帧接口）。
    pub async fn respond_raw(&self, route_id: &str, payload: Payload) -> Result<(), SendError> {
        self.send_frame(response_frame(
            route_id,
            payload.body.to_vec(),
            payload.binary,
            FrameMode::Final,
            Vec::new(),
        ))
        .await
    }

    /// 以任意载荷发 progress。
    pub async fn progress_raw(
        &self,
        route_id: &str,
        payload: Payload,
        ext: Vec<(String, String)>,
    ) -> Result<(), SendError> {
        self.send_frame(response_frame(
            route_id,
            payload.body.to_vec(),
            payload.binary,
            FrameMode::Progress,
            ext,
        ))
        .await
    }

    /// 原样发送一帧：隧道类的帧级转发用。
    pub async fn send_frame(&self, frame: Frame) -> Result<(), SendError> {
        self.inner.caller.transport.send(frame).await
    }

    // ── 入站 ──

    /// 入站分诊。Mode 先于 body（规范 M-1）。
    pub async fn on_frame(&self, frame: Frame) -> Inbound {
        let responder_enabled = self.inner.config.responder_convenience;
        match frame.header.mode {
            // Router 不回投 heartbeat；默认模式下经 Router 仍到达即异常帧，直接忽略（规范 §1.2、C07）。
            // 响应侧便利层关闭时，只消费命中本端在途调用的 heartbeat；未命中则原帧交回适配层（规范 RE-10）。
            Some(FrameMode::Heartbeat) => {
                if responder_enabled || self.inner.caller.has_pending_raw(&frame) {
                    Inbound::Consumed
                } else {
                    Inbound::Unmatched(frame)
                }
            }
            Some(FrameMode::Cancel) => {
                if responder_enabled {
                    if let Some(route_id) = &frame.header.route_id {
                        if self.inner.responder.on_cancel(route_id) {
                            return Inbound::CancelRequested(route_id.clone());
                        }
                    }
                }
                Inbound::Unmatched(frame)
            }
            Some(FrameMode::Progress) => {
                if self.inner.caller.on_progress(&frame) {
                    Inbound::Consumed
                } else {
                    Inbound::Unmatched(frame)
                }
            }
            Some(FrameMode::Notify) => {
                if !responder_enabled {
                    return Inbound::Unmatched(frame);
                }
                match jsonrpc::parse_incoming(&frame.body) {
                    // 通知型入站不回复，即使不合法或带着 id（规范 RE-4、RE-10.3）
                    jsonrpc::IncomingMessage::Notification { method, params } => {
                        Inbound::Notification(IncomingNotification::new(
                            method,
                            params,
                            frame.header.source.clone(),
                            payload_of(&frame),
                        ))
                    }
                    _ => Inbound::Consumed,
                }
            }
            // final 或无 Mode：先尝试关联在途调用
            Some(FrameMode::Final) | None => {
                if self.inner.caller.on_final(&frame) {
                    return Inbound::Consumed;
                }
                // 带 Route-Id 的终态未命中（规范 M-11、D11）：若是 Response，默认模式打 WARN
                // 暴露关联异常；响应侧便利层关闭时（如 raw_frame_mode 隧道转发）降为 DEBUG，
                // 避免每条被转发的正常响应都刷 WARN。
                if let Some(raw) = &frame.header.route_id {
                    if jsonrpc::parse_response_envelope(&frame.body).is_some() {
                        if responder_enabled {
                            tracing::warn!(
                                route_id = %raw,
                                "terminal frame with an unrecognized Route-Id, handed to the adapter"
                            );
                        } else {
                            tracing::debug!(
                                route_id = %raw,
                                "terminal frame with an unrecognized Route-Id, handed to the adapter"
                            );
                        }
                    }
                }
                // 响应侧便利层关闭时跳过 deliver_inbound，原帧交回（规范 RE-10）；
                // 显式 final 绝不按 body 重新分类为入站请求或通知（规范 A2、M-5）
                if !responder_enabled || frame.header.mode.is_some() {
                    return Inbound::Unmatched(frame);
                }
                self.deliver_inbound(frame).await
            }
        }
    }

    /// 无 Mode 且未命中的帧才可能是入站请求或通知（规范 §2.4 的 deliver_inbound）。
    async fn deliver_inbound(&self, frame: Frame) -> Inbound {
        let Some(route_id) = frame.header.route_id.clone() else {
            return Inbound::Unmatched(frame);
        };
        // 迟到或错投的回包：它的 body 是 Response，不是发给本端的入站消息——不回复，
        // 交给适配层（规范 M-11）
        if jsonrpc::parse_response_envelope(&frame.body).is_some() {
            tracing::debug!(%route_id, "stray response frame handed to the adapter");
            return Inbound::Unmatched(frame);
        }
        match jsonrpc::parse_incoming(&frame.body) {
            jsonrpc::IncomingMessage::Request { id, method, params } => {
                let slot = self
                    .inner
                    .responder
                    .open(route_id, tokio::time::Instant::now());
                Inbound::Request(IncomingRequest::new(
                    self.inner.responder.clone(),
                    slot,
                    id,
                    method,
                    params,
                    frame.header.source.clone(),
                    payload_of(&frame),
                ))
            }
            // 无 Mode 的通知形态：发送方未带 notify 模式的过渡形态（规范 I3）
            jsonrpc::IncomingMessage::Notification { method, params } => {
                Inbound::Notification(IncomingNotification::new(
                    method,
                    params,
                    frame.header.source.clone(),
                    payload_of(&frame),
                ))
            }
            // 通知形态即使非法也不回复，记录后丢弃
            jsonrpc::IncomingMessage::InvalidNotification => {
                tracing::debug!(%route_id, "invalid inbound notification dropped");
                Inbound::Consumed
            }
            jsonrpc::IncomingMessage::NotJson => {
                self.reply_protocol_error(&route_id, jsonrpc::PARSE_ERROR, "parse error")
                    .await;
                Inbound::Consumed
            }
            jsonrpc::IncomingMessage::InvalidRequest => {
                self.reply_protocol_error(&route_id, jsonrpc::INVALID_REQUEST, "invalid request")
                    .await;
                Inbound::Consumed
            }
        }
    }

    /// 响应侧便利层生成的协议错误：`id: null` 的 final（规范 RE-10）。它是 O4，不是 Router 的 I7 / I8。
    async fn reply_protocol_error(&self, route_id: &str, code: i64, message: &str) {
        let frame = response_frame(
            route_id,
            jsonrpc::serialize_error(&Value::Null, code, message, None),
            None,
            FrameMode::Final,
            Vec::new(),
        );
        if let Err(error) = self.send_frame(frame).await {
            tracing::debug!(%route_id, ?error, "protocol error reply not sent");
        }
    }

    /// 连接断开或关闭：全部在途调用收敛为 Closed，不发 cancel（规范 LI-1）。
    pub fn on_disconnected(&self) {
        self.inner.caller.disconnect();
    }

    /// 测试接缝（feature = "test-support"）：让一个在途调用不经帧、直接以本地失败收敛。
    /// `key` 是它的 raw（无 raw 时是 JSON-RPC id）。返回 false 表示没有这个在途调用。
    #[cfg(feature = "test-support")]
    pub fn fail_call_for_test(&self, key: &str, error: CallError) -> bool {
        self.inner.caller.fail_for_test(key, error)
    }
}

/// 记录未命中任何在途调用、也不是可交付入站消息的帧（规范 M-11 / D11）。
///
/// 按三类情形统一日志级别与文案：
/// - `Mode == Cancel`：未命中在途请求的 cancel 帧（规范 RE-5），记 `debug` 并忽略；
/// - 带 `Route-Id`（非 cancel）：终态未命中在途调用、不按 JSON-RPC id 兜底，记 `warn`；
/// - 无 `Route-Id`：记 `debug` 并丢弃。
pub fn log_unmatched(actor: &str, frame: &Frame) {
    if frame.header.mode == Some(FrameMode::Cancel) {
        tracing::debug!(
            route_id = ?frame.header.route_id,
            "{actor}: 未命中在途请求的 cancel 帧，已忽略"
        );
        return;
    }
    if let Some(raw) = &frame.header.route_id {
        tracing::warn!(
            "{actor}: 带 Route-Id 的终态未命中在途调用，不按 id 兜底: route_id={raw}"
        );
        return;
    }
    tracing::debug!(
        target = ?frame.header.target,
        mode = ?frame.header.mode,
        "{actor}: unmatched inbound frame dropped"
    );
}

fn payload_of(frame: &Frame) -> Payload {
    Payload {
        body: bytes::Bytes::copy_from_slice(&frame.body),
        binary: frame.binary.clone(),
    }
}
