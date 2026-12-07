//! 响应侧状态机（规范 §3）：入站请求上下文、终态恰好一次、cancel 分发、心跳。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use melon_protocol::{Frame, FrameHeader, FrameMode, Message};
use serde_json::Value;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::error::{RespondError, SendError};
use crate::jsonrpc;
use crate::payload::Payload;
use crate::transport::Transport;

/// 心跳间隔缺省值（规范 RE-7）。
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

/// 一个入站请求在框架侧的状态。业务持有的上下文、cancel 查表与心跳任务共享它。
pub(crate) struct RequestSlot {
    route_id: String,
    /// final 已发出
    done: AtomicBool,
    /// 收到过 cancel 意图
    cancelled: AtomicBool,
    cancel_notify: Notify,
    /// 该 Route-Id 上一次出站帧的时刻；心跳据此重新计时
    last_sent: Mutex<Instant>,
    transport: Arc<dyn Transport>,
    heartbeat_interval: Duration,
}

pub(crate) struct Responder {
    transport: Arc<dyn Transport>,
    heartbeat_interval: Duration,
    /// 在途请求：cancel 帧按 Route-Id 查到这里。只持弱引用，业务释放上下文即自然出表。
    inflight: Mutex<HashMap<String, Weak<RequestSlot>>>,
}

impl Responder {
    pub fn new(transport: Arc<dyn Transport>, heartbeat_interval: Duration) -> Self {
        Self {
            transport,
            heartbeat_interval,
            inflight: Mutex::new(HashMap::new()),
        }
    }

    /// 登记一个即将交付业务的入站请求。
    pub(crate) fn open(&self, route_id: String, now: Instant) -> Arc<RequestSlot> {
        let slot = Arc::new(RequestSlot {
            route_id: route_id.clone(),
            done: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            cancel_notify: Notify::new(),
            last_sent: Mutex::new(now),
            transport: self.transport.clone(),
            heartbeat_interval: self.heartbeat_interval,
        });
        self.inflight
            .lock()
            .unwrap()
            .insert(route_id, Arc::downgrade(&slot));
        slot
    }

    /// 请求结束（终态已发，或上下文被释放）后出表。
    fn forget(&self, slot: &RequestSlot) {
        let mut inflight = self.inflight.lock().unwrap();
        let stale = inflight
            .get(&slot.route_id)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), slot));
        if stale {
            inflight.remove(&slot.route_id);
        }
    }

    /// 收到 cancel 意图帧（规范 RE-5）。返回 false：没有这个在途请求，或它已终态。
    pub fn on_cancel(&self, route_id: &str) -> bool {
        let slot = {
            let mut inflight = self.inflight.lock().unwrap();
            match inflight.get(route_id).and_then(Weak::upgrade) {
                Some(slot) => slot,
                None => {
                    inflight.remove(route_id);
                    return false;
                }
            }
        };
        if slot.done.load(Ordering::SeqCst) {
            return false;
        }
        slot.cancelled.store(true, Ordering::SeqCst);
        slot.cancel_notify.notify_waiters();
        true
    }
}

/// 响应方向的帧：Route-Id 原样、无 Target、核心不设 Source（规范 RE-1、RE-3）。
pub(crate) fn response_frame(
    route_id: &str,
    body: Vec<u8>,
    binary: Option<Bytes>,
    mode: FrameMode,
    ext: Vec<(String, String)>,
) -> Frame {
    Frame {
        header: FrameHeader {
            content_length: body.len() as u64,
            target: None,
            source: None,
            route_id: Some(route_id.to_string()),
            mode: Some(mode),
            extensions: ext,
        },
        body,
        binary,
    }
}

/// 入站请求的上下文：业务处理完后必须回复恰好一次。
///
/// 上下文被 drop（业务把它移出任务表）时自动从 cancel 查表里出表，心跳随之停止。
pub struct IncomingRequest {
    responder: Arc<Responder>,
    slot: Arc<RequestSlot>,
    id: Value,
    method: String,
    params: Value,
    source: Option<String>,
    payload: Payload,
}

impl IncomingRequest {
    pub(crate) fn new(
        responder: Arc<Responder>,
        slot: Arc<RequestSlot>,
        id: Value,
        method: String,
        params: Value,
        source: Option<String>,
        payload: Payload,
    ) -> Self {
        Self {
            responder,
            slot,
            id,
            method,
            params,
            source,
            payload,
        }
    }

    /// Router 的组装 id，响应时原样回带。对 SDK 不透明（规范 RE-1）。
    pub fn route_id(&self) -> &str {
        &self.slot.route_id
    }

    /// JSON-RPC id，字符串或数字；回复时原样回带（规范 RE-4）。
    pub fn id(&self) -> &Value {
        &self.id
    }

    pub fn method(&self) -> &str {
        &self.method
    }

    /// 缺省或 null 的 params 为 Null
    pub fn params(&self) -> &Value {
        &self.params
    }

    /// 调用方端点 id
    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    /// 入站请求的两段载荷
    pub fn payload(&self) -> &Payload {
        &self.payload
    }

    pub fn binary(&self) -> Option<&Bytes> {
        self.payload.binary.as_ref()
    }

    /// 是否收到过 cancel 意图（规范 RE-5）
    pub fn is_cancelled(&self) -> bool {
        self.slot.cancelled.load(Ordering::SeqCst)
    }

    /// 等到 cancel 意图到达；已收到则立即返回。
    pub async fn cancelled(&self) {
        let notified = Box::pin(self.slot.cancel_notify.notified());
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }

    /// 回复成功结果（JSON-RPC final），没有 binary。
    pub async fn respond(&self, result: Value) -> Result<(), RespondError> {
        self.respond_binary(result, None).await
    }

    /// 回复成功结果，并保留帧尾 binary（规范 §1.4：binary 独立交付，不拼入 body）。
    pub async fn respond_binary(
        &self,
        result: Value,
        binary: Option<Bytes>,
    ) -> Result<(), RespondError> {
        self.finish(jsonrpc::serialize_result(&self.id, &result), binary)
            .await
    }

    /// 回复错误（JSON-RPC final）。
    pub async fn respond_error(
        &self,
        code: i64,
        message: impl Into<String>,
        data: Option<Value>,
    ) -> Result<(), RespondError> {
        self.finish(
            jsonrpc::serialize_error(&self.id, code, &message.into(), data.as_ref()),
            None,
        )
        .await
    }

    /// 把业务侧拼好的 `Message::Response` 经当前请求上下文发出（规范 RE-2 / RE-3：
    /// 终态恰好一次由核心记账；Route-Id 原样回带、无 Target、显式 `Mode: final`）。
    ///
    /// `response` 为 [`Message::Response`] 时按 `error` / `result` 分发到
    /// [`Self::respond_error`] 或 [`Self::respond`]（缺省 `result` 补 `Value::Null`）；
    /// 非 `Response` 变体直接返回 `Ok(())`，不发帧也不消耗终态机会。
    pub async fn respond_message(&self, response: &Message) -> Result<(), RespondError> {
        let Message::Response(response) = response else {
            return Ok(());
        };
        match &response.error {
            Some(error) => {
                self.respond_error(error.code, error.message.clone(), error.data.clone())
                    .await
            }
            None => {
                self.respond(response.result.clone().unwrap_or(Value::Null))
                    .await
            }
        }
    }

    /// 以原始帧接口回 final：载荷任意，可为空（规范 RE-3）。
    pub async fn respond_payload(&self, payload: Payload) -> Result<(), RespondError> {
        self.finish(payload.body.to_vec(), payload.binary).await
    }

    async fn finish(&self, body: Vec<u8>, binary: Option<Bytes>) -> Result<(), RespondError> {
        // 终态恰好一次：第二帧在这里被拦截（规范 RE-2）
        if self.slot.done.swap(true, Ordering::SeqCst) {
            tracing::error!(route_id = %self.slot.route_id, "second final for one request, dropped");
            return Err(RespondError::AlreadyFinal);
        }
        self.responder.forget(&self.slot);
        let frame = response_frame(
            &self.slot.route_id,
            body,
            binary,
            FrameMode::Final,
            Vec::new(),
        );
        self.slot
            .transport
            .send(frame)
            .await
            .map_err(RespondError::Send)
    }

    /// 发一帧 progress：载荷任意，同样给路由续期（规范 RE-8）。
    pub async fn progress(
        &self,
        payload: Payload,
        ext: Vec<(String, String)>,
    ) -> Result<(), SendError> {
        let frame = response_frame(
            &self.slot.route_id,
            payload.body.to_vec(),
            payload.binary,
            FrameMode::Progress,
            ext,
        );
        let sent = self.slot.transport.send(frame).await;
        if sent.is_ok() {
            self.touch(Instant::now());
        }
        sent
    }

    fn touch(&self, at: Instant) {
        *self.slot.last_sent.lock().unwrap() = at;
    }

    /// 启动心跳，句柄 drop 即停（规范 RE-7）。
    ///
    /// 心跳与请求的真实生命周期绑定：终态已发、上下文被释放、出站通道关闭，都会让它结束。
    /// 每隔一个间隔内没有为这个请求发出任何帧，才发一帧 heartbeat。
    pub fn heartbeat(&self) -> HeartbeatHandle {
        let slot = Arc::downgrade(&self.slot);
        let task = tokio::spawn(async move {
            loop {
                // 上下文已释放（移出任务表）或终态已发：结束
                let deadline = {
                    let Some(slot) = slot.upgrade() else { break };
                    if slot.done.load(Ordering::SeqCst) {
                        break;
                    }
                    let deadline = *slot.last_sent.lock().unwrap() + slot.heartbeat_interval;
                    deadline
                };
                tokio::time::sleep_until(deadline).await;
                let Some(slot) = slot.upgrade() else { break };
                if slot.done.load(Ordering::SeqCst) {
                    break;
                }
                let now = Instant::now();
                if now < *slot.last_sent.lock().unwrap() + slot.heartbeat_interval {
                    continue; // 等待期间发过别的帧，重新计时
                }
                let frame = response_frame(
                    &slot.route_id,
                    b"{}".to_vec(),
                    None,
                    FrameMode::Heartbeat,
                    Vec::new(),
                );
                if let Err(error) = slot.transport.send(frame).await {
                    tracing::debug!(route_id = %slot.route_id, ?error, "heartbeat stopped");
                    break;
                }
                *slot.last_sent.lock().unwrap() = Instant::now();
            }
        });
        HeartbeatHandle { task }
    }
}

impl Drop for IncomingRequest {
    fn drop(&mut self) {
        self.responder.forget(&self.slot);
    }
}

impl std::fmt::Debug for IncomingRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IncomingRequest")
            .field("route_id", &self.slot.route_id)
            .field("id", &self.id)
            .field("method", &self.method)
            .field("source", &self.source)
            .finish()
    }
}

/// 心跳句柄：drop 即停。任务只持上下文的弱引用，业务释放上下文时它自己也会结束。
pub struct HeartbeatHandle {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for HeartbeatHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// 入站通知：无 id，不得回复（规范 RE-4）。
#[derive(Debug)]
pub struct IncomingNotification {
    method: String,
    params: Value,
    source: Option<String>,
    payload: Payload,
}

impl IncomingNotification {
    pub(crate) fn new(
        method: String,
        params: Value,
        source: Option<String>,
        payload: Payload,
    ) -> Self {
        Self {
            method,
            params,
            source,
            payload,
        }
    }

    pub fn method(&self) -> &str {
        &self.method
    }

    pub fn params(&self) -> &Value {
        &self.params
    }

    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    pub fn payload(&self) -> &Payload {
        &self.payload
    }
}
