//! 调用侧状态机（规范 §2）：pending 表、二级匹配（raw → id）、超时、取消与放弃。

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use melon_protocol::{Frame, FrameHeader, FrameMode};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, Sleep};

use crate::error::{CallError, RpcError, SendError};
use crate::jsonrpc;
use crate::payload::Payload;
use crate::transport::{BoxSendFuture, Transport};

pub type CallResult = Result<CallOutput, CallError>;

/// 调用成功：JSON-RPC result 与可选的帧尾 binary。
#[derive(Debug, Clone, PartialEq)]
pub struct CallOutput {
    pub result: Value,
    pub binary: Option<Bytes>,
}

/// 过程事件：载荷原样交付，SDK 不解析（规范 M-7）。
#[derive(Debug, Clone, PartialEq)]
pub struct ProgressEvent {
    pub raw: String,
    pub payload: Payload,
    pub ext: Vec<(String, String)>,
}

/// 流式调用的事件。
#[derive(Debug, PartialEq)]
pub enum StreamEvent {
    Progress(ProgressEvent),
    Final(CallResult),
}

/// 发起一次调用的全部入参。
///
/// 用 [`super::RpcEndpoint::request`] 创建可以获得缺省超时与自动生成的 id、raw；
/// 也可以直接构造，向量与适配层就是这么做的。
#[derive(Debug, Clone)]
pub struct CallRequest {
    pub target: String,
    pub method: String,
    /// 为 null 时不序列化 params 键
    pub params: Value,
    /// JSON-RPC id，恒为字符串（规范 ID-5）
    pub id: String,
    /// 调用方自带的 raw Route-Id；None 是显式的无 raw 兼容路径（规范 ID-1）
    pub raw: Option<String>,
    /// None 表示不限时
    pub timeout: Option<Duration>,
    pub binary: Option<Bytes>,
}

impl CallRequest {
    /// 本地参数校验：不合规范的入参在发出任何帧之前就被拒绝。
    pub fn validate(&self) -> Result<(), CallError> {
        header_ok("id", &self.id)?;
        header_ok("target", &self.target)?;
        if let Some(raw) = &self.raw {
            // raw 与 Router 组装 id 的命名空间结构性不相交（规范 ID-3）
            if raw.contains(':') {
                return Err(CallError::InvalidInput("raw must not contain ':'".into()));
            }
            header_ok("raw", raw)?;
        }
        Ok(())
    }
}

fn header_ok(name: &str, value: &str) -> Result<(), CallError> {
    if value.is_empty() || value.contains('\r') || value.contains('\n') {
        return Err(CallError::InvalidInput(format!(
            "{name} must be non-empty and free of CR/LF"
        )));
    }
    Ok(())
}

/// 流式调用的 progress 通道容量；满了就丢（progress 不保证完整，规范 M-8）。
const PROGRESS_CAPACITY: usize = 64;

/// 一个在途调用。
pub(crate) struct Pending {
    pub raw: Option<String>,
    pub id: String,
    target: String,
    body: Vec<u8>,
    binary: Option<Bytes>,
    progress_tx: Option<mpsc::Sender<ProgressEvent>>,
    final_tx: Mutex<Option<oneshot::Sender<CallResult>>>,
    /// 请求帧已交给传输层；从未发出的调用没有在途路由，不需要 cancel
    sent: AtomicBool,
    /// 终态已交付，或已本地收敛（超时、放弃、断连）；守卫据此解除
    settled: AtomicBool,
    /// 同一调用至多一帧 cancel（规范 CA-5）
    cancel_sent: AtomicBool,
}

/// pending 表的主键。raw 与 JSON-RPC id 是两个命名空间，互不相扰。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Raw(String),
    Id(String),
}

fn key_of(pending: &Pending) -> Key {
    match &pending.raw {
        Some(raw) => Key::Raw(raw.clone()),
        None => Key::Id(pending.id.clone()),
    }
}

#[derive(Default)]
struct Table {
    by_key: HashMap<Key, Arc<Pending>>,
    /// JSON-RPC id → 主键，id 兜底关联用
    by_id: HashMap<String, Key>,
}

/// 关联路径，决定 `id: null` 的终态如何解释。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    Raw,
    Id,
}

pub(crate) struct Caller {
    pub transport: Arc<dyn Transport>,
    table: Mutex<Table>,
}

impl Caller {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self {
            transport,
            table: Mutex::new(Table::default()),
        }
    }

    /// 先登记后发送（规范 §2.3）：raw 或 id 已在途即本地拒绝。
    fn register(&self, pending: Arc<Pending>) -> Result<(), CallError> {
        let mut table = self.table.lock().unwrap();
        let key = key_of(&pending);
        if table.by_key.contains_key(&key) || table.by_id.contains_key(&pending.id) {
            return Err(CallError::RawConflict);
        }
        table.by_id.insert(pending.id.clone(), key.clone());
        table.by_key.insert(key, pending);
        Ok(())
    }

    fn unregister(&self, pending: &Pending) {
        let mut table = self.table.lock().unwrap();
        let key = key_of(pending);
        table.by_key.remove(&key);
        if table.by_id.get(&pending.id) == Some(&key) {
            table.by_id.remove(&pending.id);
        }
    }

    fn take(&self, key: &Key) -> Option<Arc<Pending>> {
        let mut table = self.table.lock().unwrap();
        let pending = table.by_key.remove(key)?;
        if table.by_id.get(&pending.id) == Some(key) {
            table.by_id.remove(&pending.id);
        }
        Some(pending)
    }

    fn find(&self, key: &Key) -> Option<Arc<Pending>> {
        self.table.lock().unwrap().by_key.get(key).cloned()
    }

    fn take_all(&self) -> Vec<Arc<Pending>> {
        let mut table = self.table.lock().unwrap();
        table.by_id.clear();
        table.by_key.drain().map(|(_, pending)| pending).collect()
    }

    /// 终态帧（Mode final 或无 Mode）的关联，优先级从高到低（规范 §2.4）。
    /// 返回 false 表示未命中任何在途调用。
    pub fn on_final(&self, frame: &Frame) -> bool {
        if let Some(raw) = &frame.header.route_id {
            return match self.take(&Key::Raw(raw.clone())) {
                Some(pending) => {
                    Self::settle(&pending, interpret(&pending, frame, Via::Raw));
                    true
                }
                // 带 Route-Id 的终态只按 raw 关联（规范 M-11）：未命中不按 id 兜底。
                // 回包带着本端不认识的 Route-Id，说明关联已经出了问题（错投，或调用在本地
                // 收敛之后终态才到）；按 id 再关联会掩盖问题或把结果错配给别的调用。
                // 日志级别（默认 WARN、关闭响应侧便利层时 DEBUG）由 endpoint 层按配置决定。
                None => false,
            };
        }

        let envelope = jsonrpc::parse_response_envelope(&frame.body);
        if let Some(id) = envelope.as_ref().and_then(|e| e.id.as_str()) {
            let key = self.table.lock().unwrap().by_id.get(id).cloned();
            if let Some(pending) = key.and_then(|key| self.take(&key)) {
                Self::settle(&pending, interpret(&pending, frame, Via::Id));
                return true;
            }
        }
        false
    }

    /// progress 帧：流式调用交付事件，非流式调用忽略。返回 false 表示没有对应的在途调用。
    pub fn on_progress(&self, frame: &Frame) -> bool {
        let Some(raw) = &frame.header.route_id else {
            return false;
        };
        let Some(pending) = self.find(&Key::Raw(raw.clone())) else {
            return false;
        };
        if let Some(tx) = &pending.progress_tx {
            let event = ProgressEvent {
                raw: raw.clone(),
                payload: Payload {
                    body: Bytes::copy_from_slice(&frame.body),
                    binary: frame.binary.clone(),
                },
                ext: frame.header.extensions.clone(),
            };
            if let Err(e) = tx.try_send(event) {
                tracing::debug!(raw, error = ?e, "progress dropped");
            }
        }
        true
    }

    /// 帧是否带 Route-Id 且命中本端在途调用（关闭响应侧便利层时判断 heartbeat 是否归本端消费）。
    pub fn has_pending_raw(&self, frame: &Frame) -> bool {
        let Some(raw) = &frame.header.route_id else {
            return false;
        };
        self.find(&Key::Raw(raw.clone())).is_some()
    }

    /// 显式取消（规范 D1）：发取消意图，继续等待终态。
    /// 返回 false 表示没有这个在途调用、它不带 raw、请求尚未发出，或 cancel 已经发过。
    pub fn cancel(&self, raw: &str) -> bool {
        match self.find(&Key::Raw(raw.to_string())) {
            Some(pending) => Self::send_cancel(&self.transport, &pending),
            None => false,
        }
    }

    /// 等待超期：本地收敛为 Timeout，并发一帧 cancel（规范 TO-2）。
    pub fn timeout(&self, pending: &Pending) -> CallResult {
        if pending.settled.swap(true, Ordering::SeqCst) {
            return Err(CallError::Closed);
        }
        self.unregister(pending);
        Self::send_cancel(&self.transport, pending);
        Err(CallError::Timeout)
    }

    /// 放弃等待：future 被 drop 时调用。移出 pending 并发一帧 cancel。
    pub fn abandon(&self, pending: &Pending) {
        if pending.settled.swap(true, Ordering::SeqCst) {
            return;
        }
        self.unregister(pending);
        pending.final_tx.lock().unwrap().take();
        Self::send_cancel(&self.transport, pending);
    }

    /// 连接断开：全部在途调用收敛为 Closed，不发 cancel（规范 LI-1）。
    pub fn disconnect(&self) {
        for pending in self.take_all() {
            Self::settle(&pending, Err(CallError::Closed));
        }
    }

    /// 测试接缝（feature = "test-support"）：不经帧，直接让一个在途调用以本地失败收敛。
    /// 超时、断连、发送失败这类本地条件在线上没有对应的帧，适配层的测试靠它注入。
    /// 返回 false 表示没有这个在途调用。
    #[cfg(feature = "test-support")]
    pub(crate) fn fail_for_test(&self, key: &str, error: CallError) -> bool {
        let pending = self
            .take(&Key::Raw(key.to_string()))
            .or_else(|| self.take(&Key::Id(key.to_string())));
        match pending {
            Some(pending) => {
                Self::settle(&pending, Err(error));
                true
            }
            None => false,
        }
    }

    fn settle(pending: &Pending, result: CallResult) {
        if pending.settled.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(tx) = pending.final_tx.lock().unwrap().take() {
            let _ = tx.send(result);
        }
    }

    /// 非阻塞发送（规范 CA-3）：失败只记日志，cancel 是 fire-and-forget 意图帧。
    fn send_cancel(transport: &Arc<dyn Transport>, pending: &Pending) -> bool {
        let Some(raw) = &pending.raw else {
            return false;
        };
        if !pending.sent.load(Ordering::SeqCst) {
            return false;
        }
        if pending.cancel_sent.swap(true, Ordering::SeqCst) {
            return false;
        }
        let frame = Frame {
            header: FrameHeader {
                content_length: jsonrpc::CANCEL_BODY.len() as u64,
                target: Some(pending.target.clone()),
                source: None,
                route_id: Some(raw.clone()),
                mode: Some(FrameMode::Cancel),
                extensions: Vec::new(),
            },
            body: jsonrpc::CANCEL_BODY.as_bytes().to_vec(),
            binary: None,
        };
        if let Err(e) = transport.try_send(frame) {
            tracing::debug!(raw, error = ?e, "cancel frame not sent");
        }
        true
    }
}

/// 命中后的终态解释（规范 §2.4 的 interpret）。raw 只负责传输关联，不豁免 Response 校验。
fn interpret(pending: &Pending, frame: &Frame, via: Via) -> CallResult {
    let Some(envelope) = jsonrpc::parse_response_envelope(&frame.body) else {
        return Err(CallError::Decode("body is not a JSON-RPC response".into()));
    };
    if envelope.id.is_null() {
        // 框架错误与响应侧协议错误的 id 恒为 null：只在 raw 已命中时成立
        return match (via, envelope.error) {
            (Via::Raw, Some(error)) => Err(cancel_aware(error)),
            _ => Err(CallError::Decode("response id is null".into())),
        };
    }
    // Response id 必须等于原请求的 id；不符时消费当前 pending，不再匹配其它 pending（规范 M-9）
    if envelope.id.as_str() != Some(pending.id.as_str()) {
        // 两个 id 都按 JSON 形式给出，与 TS 侧的文案一致
        return Err(CallError::Decode(format!(
            "response id {} does not match request id {}",
            envelope.id,
            Value::String(pending.id.clone())
        )));
    }
    match envelope.error {
        Some(error) => Err(cancel_aware(error)),
        None => Ok(CallOutput {
            result: envelope.result.unwrap_or(Value::Null),
            binary: frame.binary.clone(),
        }),
    }
}

/// 取消终态（-32800）收敛为 Cancelled（规范 D1、D3）。
fn cancel_aware(error: RpcError) -> CallError {
    if error.code == jsonrpc::CANCELLED_CODE {
        CallError::Cancelled
    } else {
        CallError::Rpc(error)
    }
}

// ── 调用的可等待句柄 ──

fn start_send(send: &mut Option<BoxSendFuture>, cx: &mut Context<'_>) -> Started {
    if send.is_none() {
        return Started::Sending;
    }
    match send.as_mut().unwrap().as_mut().poll(cx) {
        Poll::Ready(Ok(())) => {
            *send = None;
            Started::Sent
        }
        Poll::Ready(Err(error)) => Started::Failed(error),
        Poll::Pending => Started::Sending,
    }
}

enum Started {
    Sending,
    Sent,
    Failed(SendError),
}

type PendingParts = (
    Arc<Pending>,
    oneshot::Receiver<CallResult>,
    Option<mpsc::Receiver<ProgressEvent>>,
    Option<Pin<Box<Sleep>>>,
);

fn pending_from(request: &CallRequest, streaming: bool, now: Instant) -> PendingParts {
    let body = jsonrpc::serialize_request(&request.id, &request.method, &request.params);
    let (final_tx, final_rx) = oneshot::channel();
    let (progress_tx, progress_rx) = if streaming {
        let (tx, rx) = mpsc::channel(PROGRESS_CAPACITY);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let sleep = request
        .timeout
        .map(|d| Box::pin(tokio::time::sleep_until(now + d)));
    let pending = Arc::new(Pending {
        raw: request.raw.clone(),
        id: request.id.clone(),
        target: request.target.clone(),
        body,
        binary: request.binary.clone(),
        progress_tx,
        final_tx: Mutex::new(Some(final_tx)),
        sent: AtomicBool::new(false),
        settled: AtomicBool::new(false),
        cancel_sent: AtomicBool::new(false),
    });
    (pending, final_rx, progress_rx, sleep)
}

fn request_frame(pending: &Pending) -> Frame {
    Frame {
        header: FrameHeader {
            content_length: pending.body.len() as u64,
            target: Some(pending.target.clone()),
            source: None,
            route_id: pending.raw.clone(),
            mode: None,
            extensions: Vec::new(),
        },
        body: pending.body.clone(),
        binary: pending.binary.clone(),
    }
}

/// 普通调用：实现 [`Future`]，终态到达时产出结果。
///
/// future 被 drop（超时包装、select 竞争失败、任务 abort）即放弃等待，并经非阻塞通道
/// 发出一帧 cancel（规范 CA-4、R12）。
pub struct CallFuture {
    caller: Arc<Caller>,
    pending: Arc<Pending>,
    send: Option<BoxSendFuture>,
    rx: oneshot::Receiver<CallResult>,
    sleep: Option<Pin<Box<Sleep>>>,
    finished: bool,
}

impl CallFuture {
    pub(crate) fn start(caller: &Arc<Caller>, request: CallRequest) -> Result<Self, CallError> {
        request.validate()?;
        let (pending, rx, _, sleep) = pending_from(&request, false, Instant::now());
        caller.register(pending.clone())?;
        let send = caller.transport.send(request_frame(&pending));
        Ok(Self {
            caller: caller.clone(),
            pending,
            send: Some(send),
            rx,
            sleep,
            finished: false,
        })
    }

    pub fn raw(&self) -> Option<&str> {
        self.pending.raw.as_deref()
    }

    fn finish(&mut self) {
        self.finished = true;
        self.send = None;
        self.sleep = None;
    }
}

impl Future for CallFuture {
    type Output = CallResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<CallResult> {
        let this = &mut *self;
        if this.finished {
            panic!("CallFuture polled after completion");
        }
        if !this.pending.sent.load(Ordering::SeqCst) {
            match start_send(&mut this.send, cx) {
                Started::Sending => return Poll::Pending,
                Started::Sent => this.pending.sent.store(true, Ordering::SeqCst),
                Started::Failed(error) => {
                    // 没有在途调用：登记撤销，不发 cancel
                    this.finished = true;
                    this.caller.unregister(&this.pending);
                    this.pending.settled.store(true, Ordering::SeqCst);
                    this.pending.final_tx.lock().unwrap().take();
                    tracing::debug!(error = ?error, "request frame not sent");
                    return Poll::Ready(Err(CallError::NotReady));
                }
            }
        }
        match Pin::new(&mut this.rx).poll(cx) {
            Poll::Ready(Ok(result)) => {
                this.finish();
                return Poll::Ready(result);
            }
            Poll::Ready(Err(_)) => {
                this.finish();
                return Poll::Ready(Err(CallError::Closed));
            }
            Poll::Pending => {}
        }
        if let Some(sleep) = &mut this.sleep {
            if sleep.as_mut().poll(cx).is_ready() {
                let result = this.caller.timeout(&this.pending);
                this.finish();
                return Poll::Ready(result);
            }
        }
        Poll::Pending
    }
}

impl Drop for CallFuture {
    fn drop(&mut self) {
        if !self.finished {
            self.caller.abandon(&self.pending);
        }
    }
}

/// 流式调用：依次产出 progress 事件与终态（规范 §2.9）。
pub struct CallStream {
    caller: Arc<Caller>,
    pending: Arc<Pending>,
    send: Option<BoxSendFuture>,
    rx: oneshot::Receiver<CallResult>,
    progress: Option<mpsc::Receiver<ProgressEvent>>,
    sleep: Option<Pin<Box<Sleep>>>,
    finished: bool,
}

impl CallStream {
    pub(crate) fn start(caller: &Arc<Caller>, request: CallRequest) -> Result<Self, CallError> {
        request.validate()?;
        let (pending, rx, progress, sleep) = pending_from(&request, true, Instant::now());
        caller.register(pending.clone())?;
        let send = caller.transport.send(request_frame(&pending));
        Ok(Self {
            caller: caller.clone(),
            pending,
            send: Some(send),
            rx,
            progress,
            sleep,
            finished: false,
        })
    }

    pub fn raw(&self) -> Option<&str> {
        self.pending.raw.as_deref()
    }

    pub fn id(&self) -> &str {
        &self.pending.id
    }

    /// 显式取消（规范 D1）：发取消意图，继续等终态。
    pub fn cancel(&self) -> bool {
        match &self.pending.raw {
            Some(raw) => self.caller.cancel(raw),
            None => false,
        }
    }

    fn finish(&mut self) {
        self.finished = true;
        self.send = None;
        self.sleep = None;
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<StreamEvent>> {
        if !self.pending.sent.load(Ordering::SeqCst) {
            match start_send(&mut self.send, cx) {
                Started::Sending => return Poll::Pending,
                Started::Sent => self.pending.sent.store(true, Ordering::SeqCst),
                Started::Failed(error) => {
                    self.finish();
                    self.caller.unregister(&self.pending);
                    self.pending.settled.store(true, Ordering::SeqCst);
                    self.pending.final_tx.lock().unwrap().take();
                    tracing::debug!(error = ?error, "request frame not sent");
                    return Poll::Ready(Some(StreamEvent::Final(Err(CallError::NotReady))));
                }
            }
        }
        // 先排空已到的 progress，再交付终态：同一调用的帧按到达顺序交付（规范 M-8）
        if let Some(progress) = &mut self.progress {
            if let Poll::Ready(Some(event)) = progress.poll_recv(cx) {
                return Poll::Ready(Some(StreamEvent::Progress(event)));
            }
        }
        match Pin::new(&mut self.rx).poll(cx) {
            Poll::Ready(Ok(result)) => {
                self.finish();
                return Poll::Ready(Some(StreamEvent::Final(result)));
            }
            Poll::Ready(Err(_)) => {
                self.finish();
                return Poll::Ready(Some(StreamEvent::Final(Err(CallError::Closed))));
            }
            Poll::Pending => {}
        }
        if let Some(sleep) = &mut self.sleep {
            if sleep.as_mut().poll(cx).is_ready() {
                let result = self.caller.timeout(&self.pending);
                self.finish();
                return Poll::Ready(Some(StreamEvent::Final(result)));
            }
        }
        Poll::Pending
    }

    /// 取下一个事件；终态之后再调用返回 None。
    pub async fn next(&mut self) -> Option<StreamEvent> {
        if self.finished {
            return None;
        }
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }
}

impl Drop for CallStream {
    fn drop(&mut self) {
        if !self.finished {
            self.caller.abandon(&self.pending);
        }
    }
}
