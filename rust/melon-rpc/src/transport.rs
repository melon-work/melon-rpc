//! 出站通道抽象：核心与传输之间唯一的接缝。

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use melon_protocol::{Frame, FrameMode};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::error::SendError;

/// Host 端点的 Source。Host 不过 transport，出站帧必须自己带 Source。
pub const HOST_SOURCE: &str = "#host";

/// 发送 future 不借用 self：实现把需要的句柄（如通道发送端）克隆进 future，
/// 这样调用方可以把它存进自己的状态机里分次 poll。
pub type BoxSendFuture = Pin<Box<dyn Future<Output = Result<(), SendError>> + Send + 'static>>;

/// 核心零 IO：所有出站帧都经这里交给适配层。
pub trait Transport: Send + Sync + 'static {
    /// 可等待容量的发送：请求、回复、通知、心跳。
    fn send(&self, frame: Frame) -> BoxSendFuture;
    /// 非阻塞发送：cancel 的发送路径。Rust 的 Drop 不能 await，取消守卫只能走这里。
    fn try_send(&self, frame: Frame) -> Result<(), SendError>;
}

/// 基于 mpsc 的适配。Host、内部插件、stdio 插件都已持有通往写端的 Frame 通道，直接接上。
#[derive(Clone)]
pub struct ChannelTransport {
    tx: mpsc::Sender<Frame>,
}

impl ChannelTransport {
    pub fn new(tx: mpsc::Sender<Frame>) -> Self {
        Self { tx }
    }
}

impl Transport for ChannelTransport {
    fn send(&self, frame: Frame) -> BoxSendFuture {
        let tx = self.tx.clone();
        Box::pin(async move { tx.send(frame).await.map_err(|_| SendError::Closed) })
    }

    fn try_send(&self, frame: Frame) -> Result<(), SendError> {
        self.tx.try_send(frame).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => SendError::Full,
            mpsc::error::TrySendError::Closed(_) => SendError::Closed,
        })
    }
}

/// Host 接入：出站帧的 Source 在出口无条件覆盖为 `#host`（规范 §1.1、§4）。
/// 核心产出的帧 Source 恒为空，调用方预填的值也不被信任。
pub struct HostTransport<T: Transport> {
    inner: Arc<T>,
}

impl<T: Transport> HostTransport<T> {
    pub fn new(inner: Arc<T>) -> Self {
        Self { inner }
    }
}

impl<T: Transport> Transport for HostTransport<T> {
    fn send(&self, mut frame: Frame) -> BoxSendFuture {
        frame.header.source = Some(HOST_SOURCE.to_string());
        self.inner.send(frame)
    }

    fn try_send(&self, mut frame: Frame) -> Result<(), SendError> {
        frame.header.source = Some(HOST_SOURCE.to_string());
        self.inner.try_send(frame)
    }
}

/// 出站请求与通知帧的 `params: null` 保形（迁移零行为变化的过渡适配，规范 §1.1 O1/O2、§4）。
///
/// 核心序列化器对 null 的 params 省略键：请求 body 是 `{jsonrpc, id, method}` 三键，
/// 通知 body 是 `{jsonrpc, method}` 两键；迁移前各接入用 `Message::request_with_id` /
/// `Message::notification` 拼帧，`params` 恒写出，null 时是 `"params":null`。线上字节
/// 因此有两种形态并存，而缺键的 Request 曾被 `Message` 的 untagged 枚举误判为 Response
/// （`params` 是必填键时无参请求落入 Response 变体，host 不响应；melon-protocol `message.rs`
/// 的 `Request.params` 注释，修复提交 a135233d），未含该修复的旧后端仍是这个行为。调用点确有
/// 传 null 的路径的接入（Host 的 `client/prepare` 无 params 透传、内部插件 #core-info 的
/// `entity/list`、melon-client 的 `call` / `notify` 等）在出口把缺省的 params 键补回，
/// 线上字节不变。
///
/// 只认核心产出的请求与通知帧形态：
/// - 请求：有 Target、无 Mode、body 恰为 `{jsonrpc, id, method}` 三键对象；
/// - 通知：有 Target、`Mode == Notify`、body 恰为 `{jsonrpc, method}` 两键对象。
///
/// 回复帧（无 Target）、cancel 等其它 Mode 的帧、已带 params 的请求或通知、其它 body 一律不动。
/// 与 [`HostTransport`] 叠加时放在它的内侧（Source 与 body 两处改动互不影响）。
pub struct NullParamsTransport<T: Transport> {
    inner: T,
}

impl<T: Transport> NullParamsTransport<T> {
    pub fn new(inner: T) -> Self {
        Self { inner }
    }
}

impl<T: Transport> Transport for NullParamsTransport<T> {
    fn send(&self, mut frame: Frame) -> BoxSendFuture {
        restore_null_params(&mut frame);
        self.inner.send(frame)
    }

    fn try_send(&self, mut frame: Frame) -> Result<(), SendError> {
        restore_null_params(&mut frame);
        self.inner.try_send(frame)
    }
}

fn restore_null_params(frame: &mut Frame) {
    if frame.header.target.is_none() || frame.body.last() != Some(&b'}') {
        return;
    }
    let is_request = frame.header.mode.is_none();
    let is_notify = frame.header.mode == Some(FrameMode::Notify);
    if !is_request && !is_notify {
        return;
    }
    let Ok(Value::Object(keys)) = serde_json::from_slice::<Value>(&frame.body) else {
        return;
    };
    let missing_null_params = if is_request {
        keys.len() == 3
            && keys.contains_key("jsonrpc")
            && keys.contains_key("id")
            && keys.contains_key("method")
    } else {
        keys.len() == 2 && keys.contains_key("jsonrpc") && keys.contains_key("method")
    };
    if !missing_null_params {
        return;
    }
    // 缺 params 键 ⟺ 调用方传的是 Value::Null：紧凑对象直接追加 `,"params":null}`
    let mut body = Vec::with_capacity(frame.body.len() + 15);
    body.extend_from_slice(&frame.body[..frame.body.len() - 1]);
    body.extend_from_slice(b",\"params\":null}");
    frame.header.content_length = body.len() as u64;
    frame.body = body;
}
