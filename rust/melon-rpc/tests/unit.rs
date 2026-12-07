//! 核心行为的单元测试：补向量没有覆盖的部分——适配器的出口规则、终态记账的返回值、
//! 取消信号、未命中帧的归属。跨语言的契约由 `rpc_vectors` 锁定，这里只测 Rust 侧的细节。

use std::sync::Arc;
use std::time::Duration;

use melon_protocol::{Frame, FrameHeader, FrameMode, Message, Response};
use melon_rpc::{
    log_unmatched, BoxSendFuture, CallOutput, CallRequest, ChannelTransport, HostTransport,
    Inbound, NullParamsTransport, Payload, RespondError, RpcConfig, RpcEndpoint, SendError,
    Transport, HOST_SOURCE,
};
use serde_json::{json, Value};
use tokio::sync::mpsc;

struct FakeTransport {
    tx: mpsc::UnboundedSender<Frame>,
}

impl Transport for FakeTransport {
    fn send(&self, frame: Frame) -> BoxSendFuture {
        let tx = self.tx.clone();
        Box::pin(async move { tx.send(frame).map_err(|_| SendError::Closed) })
    }

    fn try_send(&self, frame: Frame) -> Result<(), SendError> {
        self.tx.send(frame).map_err(|_| SendError::Closed)
    }
}

fn endpoint() -> (RpcEndpoint, mpsc::UnboundedReceiver<Frame>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        RpcEndpoint::new(Arc::new(FakeTransport { tx }), RpcConfig::default()),
        rx,
    )
}

fn request(route: &str, id: &str) -> CallRequest {
    CallRequest {
        target: "#t".into(),
        method: "m".into(),
        params: Value::Null,
        id: id.to_string(),
        raw: Some(route.into()),
        timeout: None,
        binary: None,
    }
}

/// 响应方收到的入站请求帧：Route-Id 是组装 id，无 Mode
fn inbound_request(route: &str, id: Value) -> Frame {
    let body =
        serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": id, "method": "m", "params": {}}))
            .unwrap();
    Frame {
        header: FrameHeader {
            content_length: body.len() as u64,
            target: None,
            source: Some("caller".into()),
            route_id: Some(route.into()),
            mode: None,
            extensions: Vec::new(),
        },
        body,
        binary: None,
    }
}

fn with_mode(mut frame: Frame, mode: FrameMode) -> Frame {
    frame.header.mode = Some(mode);
    frame
}

#[tokio::test]
async fn host_transport_overwrites_source_on_egress() {
    let (tx, mut rx) = mpsc::channel(8);
    let transport = HostTransport::new(Arc::new(ChannelTransport::new(tx)));

    // 调用方预填的 Source 不被信任，出口一律覆盖
    let mut prefill = Frame::with_route_id("sys:r1", b"{}".to_vec());
    prefill.header.source = Some("#spoofed".into());
    transport.send(prefill).await.unwrap();
    assert_eq!(
        rx.recv().await.unwrap().header.source.as_deref(),
        Some(HOST_SOURCE)
    );

    let mut prefill = Frame::with_route_id("sys:r2", b"{}".to_vec());
    prefill.header.source = Some("#spoofed".into());
    transport.try_send(prefill).unwrap();
    assert_eq!(
        rx.recv().await.unwrap().header.source.as_deref(),
        Some(HOST_SOURCE)
    );
}

#[tokio::test]
async fn channel_transport_reports_queue_states() {
    let (tx, mut rx) = mpsc::channel(1);
    let transport = ChannelTransport::new(tx);

    transport
        .try_send(Frame::with_route_id("r1", Vec::new()))
        .unwrap();
    assert_eq!(
        transport.try_send(Frame::with_route_id("r2", Vec::new())),
        Err(SendError::Full),
        "a bounded queue at capacity reports Full without blocking"
    );
    assert_eq!(
        rx.recv().await.unwrap().header.route_id.as_deref(),
        Some("r1")
    );

    drop(rx);
    assert_eq!(
        transport.try_send(Frame::with_route_id("r3", Vec::new())),
        Err(SendError::Closed)
    );
    assert_eq!(
        transport.send(Frame::with_route_id("r4", Vec::new())).await,
        Err(SendError::Closed)
    );
}

/// `params: null` 保形只认核心产出的三键请求帧：补回 `,"params":null}`，Content-Length 同步；
/// `send` 与 `try_send` 走同一出口。
#[tokio::test]
async fn null_params_transport_restores_the_omitted_params_key() {
    let (tx, mut rx) = mpsc::channel(8);
    let transport = NullParamsTransport::new(ChannelTransport::new(tx));

    let request = Frame::with_target(
        "#host",
        br#"{"jsonrpc":"2.0","id":"c1","method":"entity/list"}"#.to_vec(),
    );
    let original_len = request.header.content_length;
    transport.send(request).await.unwrap();
    let frame = rx.recv().await.unwrap();
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","id":"c1","method":"entity/list","params":null}"#.as_slice()
    );
    assert_eq!(frame.header.content_length, frame.body.len() as u64);
    // 结尾的 `}` 换成 `,"params":null}`：净增 14 字节
    assert_eq!(frame.header.content_length, original_len + 14);
    assert_eq!(frame.header.target.as_deref(), Some("#host"));
    assert_eq!(frame.header.source, None, "保形不改头部的其它字段");
    assert_eq!(frame.header.mode, None);

    transport
        .try_send(Frame::with_target(
            "#host",
            br#"{"jsonrpc":"2.0","id":"c2","method":"m"}"#.to_vec(),
        ))
        .unwrap();
    assert_eq!(
        rx.recv().await.unwrap().body,
        br#"{"jsonrpc":"2.0","id":"c2","method":"m","params":null}"#.as_slice()
    );

    // 其它帧一律不动（body 逐字节、头部逐字段）：带 params 的请求、显式 params:null、
    // 回复帧（无 Target）、带 Mode 的帧、非三键或不合法的 body
    let untouched = [
        Frame::with_target(
            "#t",
            br#"{"jsonrpc":"2.0","id":"c3","method":"m","params":{}}"#.to_vec(),
        ),
        Frame::with_target(
            "#t",
            br#"{"jsonrpc":"2.0","id":"c3","method":"m","params":null}"#.to_vec(),
        ),
        Frame::with_route_id("a:c1", br#"{"jsonrpc":"2.0","id":"c3","method":"m"}"#.to_vec()),
        with_mode(
            Frame::with_target(
                "#t",
                br#"{"jsonrpc":"2.0","id":"c3","method":"$/cancel","params":{}}"#.to_vec(),
            ),
            FrameMode::Cancel,
        ),
        with_mode(
            Frame::with_target(
                "#t",
                br#"{"jsonrpc":"2.0","id":"c3","method":"m"}"#.to_vec(),
            ),
            FrameMode::Notify,
        ),
        Frame::with_target("#t", b"{}".to_vec()),
        Frame::with_target("#t", b"[]".to_vec()),
        Frame::with_target("#t", b"{not json".to_vec()),
        Frame::with_target("#t", br#"{"jsonrpc":"2.0","id":"c3","result":1}"#.to_vec()),
    ];
    for frame in untouched {
        let before = frame.clone();
        transport.send(frame).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), before);
    }

    // 发送失败照常上抛，保形不吞错
    drop(rx);
    let request = Frame::with_target("#host", br#"{"jsonrpc":"2.0","id":"c9","method":"m"}"#.to_vec());
    assert_eq!(transport.send(request).await, Err(SendError::Closed));
}

/// 适配层注入的生成器决定 `request()` 产出的 raw 与 id 形态（规范 ID-4）。
#[test]
fn config_generators_shape_the_generated_id_and_raw() {
    let (tx, _rx) = mpsc::channel(1);
    let endpoint = RpcEndpoint::new(
        Arc::new(ChannelTransport::new(tx)),
        RpcConfig::default()
            .with_raw_id_generator(|| "info-raw".to_string())
            .with_jsonrpc_id_generator(|| "info-id".to_string()),
    );
    let made = endpoint.request("#host", "entity/list", Value::Null);
    assert_eq!(made.raw.as_deref(), Some("info-raw"));
    assert_eq!(made.id, "info-id");
    assert_eq!(made.target, "#host");
    assert_eq!(made.method, "entity/list");
    assert_eq!(made.timeout, None);
}

#[tokio::test]
async fn second_final_is_rejected_and_stays_off_the_wire() {
    let (endpoint, mut rx) = endpoint();
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:c1", json!("s1")))
        .await
    else {
        panic!("expected a request");
    };

    ctx.respond(json!({"ok": true})).await.unwrap();
    // 终态恰好一次：第二帧在框架侧被拦截，返回值让调用方知道
    assert_eq!(
        ctx.respond(json!({"again": true})).await,
        Err(RespondError::AlreadyFinal)
    );
    assert_eq!(
        ctx.respond_payload(Payload::empty()).await,
        Err(RespondError::AlreadyFinal)
    );

    let only = rx.try_recv().unwrap();
    assert_eq!(only.header.mode, Some(FrameMode::Final));
    assert_eq!(only.header.source, None, "the core never sets Source");
    assert!(rx.try_recv().is_err(), "exactly one final frame is sent");
}

#[tokio::test]
async fn cancel_signal_wakes_the_waiting_business_logic() {
    let (endpoint, _rx) = endpoint();
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:c1", json!("s1")))
        .await
    else {
        panic!("expected a request");
    };
    let ctx = Arc::new(ctx);
    assert!(!ctx.is_cancelled());

    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let waiter = {
        let ctx = ctx.clone();
        tokio::spawn(async move {
            ctx.cancelled().await;
            let _ = done_tx.send(());
        })
    };
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "nothing has cancelled the request yet"
    );

    let inbound = endpoint
        .on_frame(with_mode(
            Frame::with_route_id("caller:c1", Vec::new()),
            FrameMode::Cancel,
        ))
        .await;
    assert!(matches!(inbound, Inbound::CancelRequested(ref route) if route == "caller:c1"));

    tokio::time::timeout(Duration::from_secs(1), &mut done_rx)
        .await
        .unwrap()
        .unwrap();
    assert!(ctx.is_cancelled());
    // 已经取消过的请求，再等立即返回
    tokio::time::timeout(Duration::from_secs(1), ctx.cancelled())
        .await
        .unwrap();
}

#[tokio::test]
async fn dropping_an_unpolled_call_puts_nothing_on_the_wire() {
    let (endpoint, mut rx) = endpoint();
    let future = endpoint.call_with(request("c1", "1")).unwrap();
    drop(future);
    tokio::task::yield_now().await;
    assert!(
        rx.try_recv().is_err(),
        "a request that was never sent has no route to cancel"
    );

    // raw 随之释放，可以复用
    assert!(endpoint.call_with(request("c1", "1")).is_ok());
}

#[tokio::test]
async fn explicit_cancel_keeps_waiting_for_the_real_terminal() {
    let (endpoint, mut rx) = endpoint();
    let future = endpoint.call_with(request("c1", "s1")).unwrap();
    let (tx, result) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = tx.send(future.await);
    });
    tokio::task::yield_now().await;
    assert_eq!(
        rx.try_recv().unwrap().header.route_id.as_deref(),
        Some("c1"),
        "the request went out"
    );

    assert!(endpoint.cancel("c1"), "first cancel sends the intent frame");
    assert!(!endpoint.cancel("c1"), "a second cancel is not resent");
    let cancel = rx.try_recv().unwrap();
    assert_eq!(cancel.header.mode, Some(FrameMode::Cancel));
    assert_eq!(cancel.header.target.as_deref(), Some("#t"));
    assert!(rx.try_recv().is_err(), "no second cancel frame");

    // 取消只是意图：任务其实已完成，真实结果原样交付（规范 D1）
    let body = serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": "s1", "result": 42})).unwrap();
    let final_frame = with_mode(
        Frame {
            header: FrameHeader {
                content_length: body.len() as u64,
                target: None,
                source: Some("#t".into()),
                route_id: Some("c1".into()),
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        },
        FrameMode::Final,
    );
    assert!(matches!(
        endpoint.on_frame(final_frame).await,
        Inbound::Consumed
    ));
    let Ok(CallOutput { result, .. }) = result.await.unwrap() else {
        panic!("the real result must be delivered");
    };
    assert_eq!(result, json!(42));
}

#[tokio::test]
async fn unmatched_frames_are_handed_to_the_adapter() {
    let (endpoint, _rx) = endpoint();

    // 没有对应在途对象的 final / progress / cancel 都交给适配层：隧道中继需要透传它们
    for mode in [FrameMode::Final, FrameMode::Progress, FrameMode::Cancel] {
        let frame = with_mode(Frame::with_route_id("nobody:r1", Vec::new()), mode);
        assert!(
            matches!(endpoint.on_frame(frame).await, Inbound::Unmatched(_)),
            "{mode:?}"
        );
    }

    // heartbeat 例外：Router 不回投，经 Router 仍到达即异常帧，直接忽略
    let heartbeat = with_mode(
        Frame::with_route_id("nobody:r1", b"{}".to_vec()),
        FrameMode::Heartbeat,
    );
    assert!(matches!(
        endpoint.on_frame(heartbeat).await,
        Inbound::Consumed
    ));

    // 可交付的入站消息不算未命中
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:r1", json!("s1")))
        .await
    else {
        panic!("expected a request");
    };
    assert_eq!(ctx.route_id(), "caller:r1");
    ctx.respond(Value::Null).await.unwrap();
}

#[tokio::test]
async fn terminal_with_unrecognized_route_id_is_never_matched_by_id() {
    let (endpoint, mut rx) = endpoint();
    let (tx1, mut first) = tokio::sync::oneshot::channel();
    let future = endpoint.call_with(request("c1", "s1")).unwrap();
    tokio::spawn(async move {
        let _ = tx1.send(future.await);
    });
    let (tx2, mut second) = tokio::sync::oneshot::channel();
    let future = endpoint.call_with(request("c2", "s2")).unwrap();
    tokio::spawn(async move {
        let _ = tx2.send(future.await);
    });
    tokio::task::yield_now().await;
    assert_eq!(rx.try_recv().unwrap().header.route_id.as_deref(), Some("c1"));
    assert_eq!(rx.try_recv().unwrap().header.route_id.as_deref(), Some("c2"));

    // 带本端不认识的 Route-Id 的回包：body 的 id 恰好是在途调用 s2 的 id，也不得按 id 关联。
    // 无 Mode 与显式 final 一样，原样交给适配层（规范 M-11）
    for mode in [None, Some(FrameMode::Final)] {
        let mut frame = Frame::with_route_id(
            "web-other",
            br#"{"jsonrpc":"2.0","id":"s2","result":{"size":9}}"#.to_vec(),
        );
        frame.header.mode = mode;
        let inbound = endpoint.on_frame(frame).await;
        assert!(
            matches!(inbound, Inbound::Unmatched(ref f) if f.header.route_id.as_deref() == Some("web-other")),
            "{mode:?}: handed to the adapter, not matched by id"
        );
    }
    // 晚到的框架错误（id:null）：是回包，不是入站请求，不回复协议错误
    let late = Frame::with_route_id(
        "web-other",
        br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32005,"message":"route expired"}}"#.to_vec(),
    );
    assert!(matches!(endpoint.on_frame(late).await, Inbound::Unmatched(_)));

    tokio::task::yield_now().await;
    assert!(matches!(first.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
    assert!(matches!(second.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
    assert!(rx.try_recv().is_err(), "a stray response is never answered");

    // 之后的合法终态各收各的
    for (route, id) in [("c1", "s1"), ("c2", "s2")] {
        let body = format!(r#"{{"jsonrpc":"2.0","id":"{id}","result":{{"size":1}}}}"#);
        let frame = with_mode(Frame::with_route_id(route, body.into_bytes()), FrameMode::Final);
        assert!(matches!(endpoint.on_frame(frame).await, Inbound::Consumed));
    }
    assert_eq!(first.await.unwrap().unwrap().result, json!({"size": 1}));
    assert_eq!(second.await.unwrap().unwrap().result, json!({"size": 1}));
}

#[tokio::test]
async fn generated_request_carries_string_id_and_colon_free_raw() {
    let (endpoint, mut rx) = endpoint();
    let made = endpoint.request("#core-fs", "fs/readFile", json!({"path": "a"}));
    assert!(!made.id.is_empty() && !made.id.contains(':'));
    assert!(made
        .raw
        .as_deref()
        .is_some_and(|raw| !raw.is_empty() && !raw.contains(':')));
    assert_eq!(
        made.timeout, None,
        "the core has no built-in default timeout"
    );

    // 两个请求的 id 与 raw 互不相同
    let again = endpoint.request("#core-fs", "fs/readFile", Value::Null);
    assert_ne!(made.id, again.id);
    assert_ne!(made.raw, again.raw);

    let (raw, id) = (made.raw.clone().unwrap(), made.id.clone());
    let future = endpoint.call_with(made).unwrap();
    let task = tokio::spawn(async move {
        let _ = future.await;
    });
    tokio::task::yield_now().await;
    let frame = rx.try_recv().unwrap();
    assert_eq!(frame.header.target.as_deref(), Some("#core-fs"));
    assert_eq!(frame.header.route_id.as_deref(), Some(raw.as_str()));
    assert_eq!(frame.header.source, None);
    assert_eq!(frame.header.mode, None);
    // 请求 body 的键序是两端共同遵守的确定性约束：jsonrpc、id、method、params
    let body = String::from_utf8(frame.body).unwrap();
    assert!(body.starts_with(&format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":\"{id}\",\"method\":\"fs/readFile\",\"params\":"
    )));

    // 已发出的调用被放弃：恰好一帧 cancel
    task.abort();
    tokio::task::yield_now().await;
    let cancel = rx.try_recv().unwrap();
    assert_eq!(cancel.header.mode, Some(FrameMode::Cancel));
    assert_eq!(cancel.header.route_id.as_deref(), Some(raw.as_str()));
    assert!(rx.try_recv().is_err());
}

// ── 响应侧便利层开关（规范 RE-10）与未命中 Route-Id 终态日志级别（规范 D11）──

/// 轻量 tracing 订阅者：只把当前测试线程的日志路由到 thread-local 缓冲区，避免并发测试下
/// `with_default` 与 `NoSubscriber` 抢写 callsite interest 缓存；不引入额外 dev-dependency（规范 A12）。
struct ThreadLocalLogSubscriber;

thread_local! {
    static CAPTURED_LOGS: std::cell::RefCell<Option<Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>>> =
        const { std::cell::RefCell::new(None) };
}

struct MessageVisitor(String);

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = value.to_string();
        }
    }
}

impl tracing::Subscriber for ThreadLocalLogSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        CAPTURED_LOGS.with(|slot| {
            if let Some(buf) = slot.borrow().as_ref() {
                let mut visitor = MessageVisitor(String::new());
                event.record(&mut visitor);
                buf.lock()
                    .unwrap()
                    .push((*event.metadata().level(), visitor.0));
            }
        });
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn capture_logs<F: FnOnce()>(f: F) -> Vec<(tracing::Level, String)> {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = tracing::subscriber::set_global_default(ThreadLocalLogSubscriber);
    });
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CAPTURED_LOGS.with(|slot| *slot.borrow_mut() = None);
        }
    }
    CAPTURED_LOGS.with(|slot| *slot.borrow_mut() = Some(events.clone()));
    let _reset = Reset;
    f();
    let out = events.lock().unwrap().clone();
    out
}

#[tokio::test]
async fn responder_convenience_disabled_hands_unmatched_frames_verbatim_without_protocol_errors() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let endpoint = RpcEndpoint::new(
        Arc::new(FakeTransport { tx }),
        RpcConfig::default().with_responder_convenience(false),
    );
    assert!(!endpoint.config().responder_convenience);
    // 默认配置必须保持开启
    assert!(RpcConfig::default().responder_convenience);

    // 发起一条本端调用，用来确认命中调用侧的帧仍正常消费
    let (tx_done, done_rx) = tokio::sync::oneshot::channel();
    let future = endpoint.call_with(request("c1", "s1")).unwrap();
    tokio::spawn(async move {
        let _ = tx_done.send(future.await);
    });
    tokio::task::yield_now().await;
    assert_eq!(rx.try_recv().unwrap().header.route_id.as_deref(), Some("c1"));

    // 命中本端调用的 progress 与 heartbeat：仍被调用侧消费
    let hit_progress = with_mode(Frame::with_route_id("c1", b"{\"seq\":1}".to_vec()), FrameMode::Progress);
    assert!(matches!(endpoint.on_frame(hit_progress).await, Inbound::Consumed));
    let hit_hb = with_mode(Frame::with_route_id("c1", b"{}".to_vec()), FrameMode::Heartbeat);
    assert!(matches!(endpoint.on_frame(hit_hb).await, Inbound::Consumed));

    // 所有调用侧未消费的帧（带或不带 Route-Id、任何 Mode、任何 body，含非法 JSON / 非法 Request /
    // 合法 Request / Notify / Cancel / Progress / Heartbeat / Final）一律原帧返回 Unmatched，
    // extensions / mode / target / source / route_id / body / binary 全部逐字段保留，
    // 且绝不发送 -32700 / -32600 协议错误应答（规范 RE-10）。
    let cases: Vec<(&str, Frame)> = vec![
        (
            "invalid JSON without Mode (would reply -32700 if enabled)",
            Frame {
                header: FrameHeader {
                    content_length: 9,
                    target: Some("#me".into()),
                    source: Some("peer".into()),
                    route_id: Some("peer:r1".into()),
                    mode: None,
                    extensions: vec![("X-Trace".into(), "t1".into())],
                },
                body: b"{not json".to_vec(),
                binary: Some(bytes::Bytes::from_static(&[0x00, 0xFF, 0x07])),
            },
        ),
        (
            "invalid Request without Mode (would reply -32600 if enabled)",
            Frame {
                header: FrameHeader {
                    content_length: 44,
                    target: None,
                    source: Some("peer".into()),
                    route_id: Some("peer:r2".into()),
                    mode: None,
                    extensions: vec![("X-A".into(), "1".into()), ("X-A".into(), "2".into())],
                },
                body: br#"{"jsonrpc":"2.0","id":{},"method":"m","params":{}}"#.to_vec(),
                binary: None,
            },
        ),
        (
            "valid Request without Mode (must not produce Inbound::Request)",
            inbound_request("peer:r3", json!("q1")),
        ),
        (
            "Notify mode frame (must not produce Inbound::Notification)",
            Frame {
                header: FrameHeader {
                    content_length: 45,
                    target: Some("#me".into()),
                    source: Some("peer".into()),
                    route_id: None,
                    mode: Some(FrameMode::Notify),
                    extensions: vec![("X-Note".into(), "n".into())],
                },
                body: br#"{"jsonrpc":"2.0","method":"evt/x","params":{}}"#.to_vec(),
                binary: Some(bytes::Bytes::from_static(b"bin")),
            },
        ),
        (
            "Cancel mode frame (must not produce Inbound::CancelRequested)",
            with_mode(
                Frame::with_route_id("peer:r3", br#"{"jsonrpc":"2.0","method":"$/cancel","params":{}}"#.to_vec()),
                FrameMode::Cancel,
            ),
        ),
        (
            "unmatched Progress with binary and extensions",
            Frame {
                header: FrameHeader {
                    content_length: 42,
                    target: None,
                    source: Some("#svc".into()),
                    route_id: Some("tunnel-fwd-1".into()),
                    mode: Some(FrameMode::Progress),
                    extensions: vec![("X-Chunk".into(), "3".into())],
                },
                body: br#"{"jsonrpc":"2.0","id":"q1","result":{"p":3}}"#.to_vec(),
                binary: Some(bytes::Bytes::from_static(&[1, 2, 3])),
            },
        ),
        (
            "unmatched Heartbeat",
            with_mode(Frame::with_route_id("tunnel-fwd-1", b"{}".to_vec()), FrameMode::Heartbeat),
        ),
        (
            "unmatched Final response",
            with_mode(
                Frame::with_route_id("tunnel-fwd-1", br#"{"jsonrpc":"2.0","id":"q1","result":1}"#.to_vec()),
                FrameMode::Final,
            ),
        ),
    ];

    for (label, frame) in cases {
        let expected = frame.clone();
        match endpoint.on_frame(frame).await {
            Inbound::Unmatched(returned) => assert_eq!(returned, expected, "{label}"),
            other => panic!("{label}: expected Inbound::Unmatched, got {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "{label}: must not emit any protocol error or outbound frame"
        );
    }

    // 本端在途调用仍能正常收到终态收敛
    let final_frame = with_mode(
        Frame::with_route_id("c1", br#"{"jsonrpc":"2.0","id":"s1","result":"ok"}"#.to_vec()),
        FrameMode::Final,
    );
    assert!(matches!(endpoint.on_frame(final_frame).await, Inbound::Consumed));
    assert_eq!(done_rx.await.unwrap().unwrap().result, json!("ok"));
}

#[test]
fn unrecognized_route_id_log_level_depends_on_responder_convenience() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let stray = || {
        with_mode(
            Frame::with_route_id(
                "tunnel-fwd-99",
                br#"{"jsonrpc":"2.0","id":"x","result":{"ok":true}}"#.to_vec(),
            ),
            FrameMode::Final,
        )
    };

    // 默认模式（responder_convenience = true）：打 WARN，文案逐字不变
    let default_events = capture_logs(|| {
        rt.block_on(async {
            let (ep, _rx) = endpoint();
            assert!(matches!(ep.on_frame(stray()).await, Inbound::Unmatched(_)));
        });
    });
    let warns: Vec<_> = default_events
        .iter()
        .filter(|(lvl, _)| *lvl == tracing::Level::WARN)
        .cloned()
        .collect();
    assert_eq!(
        warns.len(),
        1,
        "default mode must emit exactly one WARN: {warns:?}"
    );
    assert_eq!(
        warns[0].1,
        "terminal frame with an unrecognized Route-Id, handed to the adapter"
    );

    // 关闭响应侧便利层（responder_convenience = false）：不得打 WARN，降级为 DEBUG
    let captured = capture_logs(|| {
        rt.block_on(async {
            let (tx, _rx) = mpsc::unbounded_channel();
            let ep = RpcEndpoint::new(
                Arc::new(FakeTransport { tx }),
                RpcConfig::default().with_responder_convenience(false),
            );
            assert!(matches!(ep.on_frame(stray()).await, Inbound::Unmatched(_)));
            // 无 Mode 的 Response 同样不得打 WARN
            let no_mode = Frame::with_route_id(
                "tunnel-fwd-100",
                br#"{"jsonrpc":"2.0","id":"y","result":1}"#.to_vec(),
            );
            assert!(matches!(ep.on_frame(no_mode).await, Inbound::Unmatched(_)));
        });
    });
    assert!(
        captured.iter().all(|(lvl, _)| *lvl != tracing::Level::WARN),
        "disabled responder_convenience must not emit WARN: {captured:?}"
    );
    assert!(
        captured.iter().any(|(lvl, msg)| {
            *lvl == tracing::Level::DEBUG
                && msg == "terminal frame with an unrecognized Route-Id, handed to the adapter"
        }),
        "expected DEBUG log when responder_convenience is disabled: {captured:?}"
    );
}

/// `NullParamsTransport` 的通知形态保形：两键 `{jsonrpc, method}` + `Mode: notify` 补回
/// `,"params":null}`；两键无 Mode、已带 params 的通知、无 Target 或其它 Mode 一律不动。
#[tokio::test]
async fn null_params_transport_restores_notification_params_key() {
    let (tx, mut rx) = mpsc::channel(8);
    let transport = NullParamsTransport::new(ChannelTransport::new(tx));

    // 两键 + Notify（send）：追加 `,"params":null}`，Content-Length 净增 14 字节
    let notify = with_mode(
        Frame::with_target("#t", br#"{"jsonrpc":"2.0","method":"evt/ping"}"#.to_vec()),
        FrameMode::Notify,
    );
    let original_len = notify.header.content_length;
    transport.send(notify).await.unwrap();
    let frame = rx.recv().await.unwrap();
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","method":"evt/ping","params":null}"#.as_slice()
    );
    assert_eq!(frame.header.content_length, frame.body.len() as u64);
    assert_eq!(frame.header.content_length, original_len + 14);
    assert_eq!(frame.header.target.as_deref(), Some("#t"));
    assert_eq!(frame.header.mode, Some(FrameMode::Notify));
    assert_eq!(frame.header.source, None);

    // try_send 走同一出口
    transport
        .try_send(with_mode(
            Frame::with_target("#t", br#"{"jsonrpc":"2.0","method":"evt/b"}"#.to_vec()),
            FrameMode::Notify,
        ))
        .unwrap();
    assert_eq!(
        rx.recv().await.unwrap().body,
        br#"{"jsonrpc":"2.0","method":"evt/b","params":null}"#.as_slice()
    );

    // 两键无 Mode 不动；带 params 的通知（对象或显式 null）不动；无 Target / 其它 Mode 不动
    let untouched = [
        Frame::with_target("#t", br#"{"jsonrpc":"2.0","method":"evt/no-mode"}"#.to_vec()),
        with_mode(
            Frame::with_target(
                "#t",
                br#"{"jsonrpc":"2.0","method":"evt/obj","params":{"k":1}}"#.to_vec(),
            ),
            FrameMode::Notify,
        ),
        with_mode(
            Frame::with_target(
                "#t",
                br#"{"jsonrpc":"2.0","method":"evt/null","params":null}"#.to_vec(),
            ),
            FrameMode::Notify,
        ),
        with_mode(
            Frame::with_route_id("a:n1", br#"{"jsonrpc":"2.0","method":"evt/no-target"}"#.to_vec()),
            FrameMode::Notify,
        ),
        with_mode(
            Frame::with_target("#t", br#"{"jsonrpc":"2.0","method":"$/cancel"}"#.to_vec()),
            FrameMode::Cancel,
        ),
    ];
    for frame in untouched {
        let before = frame.clone();
        transport.send(frame).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), before);
    }
}

/// `IncomingRequest::respond_message`：成功 / 错误（含 `data`）/ 非 Response 三种输入。
/// Route-Id 原样、无 Target、核心不设 Source、显式 `Mode: final`，id 取自入站请求上下文。
#[tokio::test]
async fn respond_message_handles_ok_error_and_non_response() {
    let (endpoint, mut rx) = endpoint();

    // 1. 成功响应（有 result）
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:ok", json!("req-1")))
        .await
    else {
        panic!("expected request");
    };
    let ok_msg = Message::response_ok(json!("req-1"), json!({"answer": 42}));
    ctx.respond_message(&ok_msg).await.unwrap();
    let frame = rx.try_recv().unwrap();
    assert_eq!(frame.header.route_id.as_deref(), Some("caller:ok"));
    assert_eq!(frame.header.target, None);
    assert_eq!(frame.header.source, None);
    assert_eq!(frame.header.mode, Some(FrameMode::Final));
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","id":"req-1","result":{"answer":42}}"#.as_slice()
    );
    assert_eq!(
        ctx.respond_message(&ok_msg).await,
        Err(RespondError::AlreadyFinal),
        "终态恰好一次仍由核心记账"
    );
    assert!(rx.try_recv().is_err());

    // 1b. 成功响应缺省 result（None）→ 补 null；数字 id 原样回带
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:null-res", json!(7)))
        .await
    else {
        panic!("expected request");
    };
    let bare_ok = Message::Response(Response {
        jsonrpc: "2.0".into(),
        id: json!(7),
        result: None,
        error: None,
    });
    ctx.respond_message(&bare_ok).await.unwrap();
    let frame = rx.try_recv().unwrap();
    assert_eq!(frame.header.route_id.as_deref(), Some("caller:null-res"));
    assert_eq!(frame.header.target, None);
    assert_eq!(frame.header.mode, Some(FrameMode::Final));
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","id":7,"result":null}"#.as_slice()
    );

    // 2. 错误响应（含 data）
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:err", json!("req-2")))
        .await
    else {
        panic!("expected request");
    };
    let err_msg =
        Message::response_err_with_data(json!("req-2"), -32001, "boom", json!({"field": "x"}));
    ctx.respond_message(&err_msg).await.unwrap();
    let frame = rx.try_recv().unwrap();
    assert_eq!(frame.header.route_id.as_deref(), Some("caller:err"));
    assert_eq!(frame.header.target, None);
    assert_eq!(frame.header.source, None);
    assert_eq!(frame.header.mode, Some(FrameMode::Final));
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","id":"req-2","error":{"code":-32001,"message":"boom","data":{"field":"x"}}}"#
            .as_slice()
    );

    // 3. 非 Response（Notification / Request）：不发帧、返回 Ok(())、不消耗终态机会
    let Inbound::Request(ctx) = endpoint
        .on_frame(inbound_request("caller:noop", json!("req-3")))
        .await
    else {
        panic!("expected request");
    };
    let notif = Message::notification("evt/x", json!({}));
    let req = Message::request_with_id("m/x", json!({}), json!("q1"));
    ctx.respond_message(&notif).await.unwrap();
    ctx.respond_message(&req).await.unwrap();
    assert!(rx.try_recv().is_err(), "非 Response 变体不得发帧");

    // 之后仍可正常回一次终态
    ctx.respond_message(&Message::response_ok(json!("req-3"), json!("after")))
        .await
        .unwrap();
    let frame = rx.try_recv().unwrap();
    assert_eq!(frame.header.route_id.as_deref(), Some("caller:noop"));
    assert_eq!(frame.header.mode, Some(FrameMode::Final));
    assert_eq!(
        frame.body,
        br#"{"jsonrpc":"2.0","id":"req-3","result":"after"}"#.as_slice()
    );
}

/// `log_unmatched` 三类未命中帧的日志级别与文案（规范 M-11 / D11）。
#[test]
fn log_unmatched_logs_level_and_message_for_all_three_classes() {
    // 1. Mode == Cancel（有/无 Route-Id 均记 DEBUG）
    let cancel_events = capture_logs(|| {
        let with_rid = with_mode(Frame::with_route_id("caller:c1", Vec::new()), FrameMode::Cancel);
        log_unmatched("#core-user", &with_rid);
        let without_rid = with_mode(Frame::with_target("#core-user", Vec::new()), FrameMode::Cancel);
        log_unmatched("#core-user", &without_rid);
    });
    assert_eq!(
        cancel_events,
        vec![
            (
                tracing::Level::DEBUG,
                "#core-user: 未命中在途请求的 cancel 帧，已忽略".to_string()
            ),
            (
                tracing::Level::DEBUG,
                "#core-user: 未命中在途请求的 cancel 帧，已忽略".to_string()
            ),
        ]
    );

    // 2. 带 Route-Id（非 cancel）：记 WARN，文案逐字保留 D8 措辞
    let warn_events = capture_logs(|| {
        let final_frame = with_mode(
            Frame::with_route_id("raw-42", br#"{"jsonrpc":"2.0","id":"x","result":1}"#.to_vec()),
            FrameMode::Final,
        );
        log_unmatched("#core-mq", &final_frame);
        let no_mode = Frame::with_route_id("raw-43", b"{}".to_vec());
        log_unmatched("host", &no_mode);
    });
    assert_eq!(
        warn_events,
        vec![
            (
                tracing::Level::WARN,
                "#core-mq: 带 Route-Id 的终态未命中在途调用，不按 id 兜底: route_id=raw-42"
                    .to_string()
            ),
            (
                tracing::Level::WARN,
                "host: 带 Route-Id 的终态未命中在途调用，不按 id 兜底: route_id=raw-43".to_string()
            ),
        ]
    );

    // 3. 无 Route-Id（非 cancel）：记 DEBUG
    let drop_events = capture_logs(|| {
        let no_route = Frame::with_target("#core-info", b"{}".to_vec());
        log_unmatched("host", &no_route);
    });
    assert_eq!(
        drop_events,
        vec![(
            tracing::Level::DEBUG,
            "host: unmatched inbound frame dropped".to_string()
        )]
    );
}
