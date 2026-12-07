//! stdio 插件适配器的单元测试：调用约定与错误字符串逐字对齐迁移前的手写 rpc.rs。
//! 跨语言的契约由 rpc_vectors 锁定（其中 `access: "plugin"` 的向量另经适配器跑一遍），
//! 这里只测适配器自己的映射与测试接缝。

use std::sync::Arc;
use std::time::Duration;

use melon_protocol::{Frame, FrameMode};
use melon_rpc::plugin::{call_error_string, PluginRpc};
use melon_rpc::{CallError, RpcError};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// 与插件一致的形态：有界 mpsc 写端通道，测试从接收端取走出站帧
fn setup() -> (Arc<PluginRpc>, mpsc::Receiver<Frame>) {
    let (tx, rx) = mpsc::channel(16);
    (Arc::new(PluginRpc::new(tx, "wtool")), rx)
}

fn spawn_call(
    rpc: Arc<PluginRpc>,
    target: &'static str,
    timeout_secs: u64,
) -> JoinHandle<Result<Value, String>> {
    tokio::spawn(async move { rpc.call(target, "m", json!({}), timeout_secs).await })
}

/// 取走出站的请求帧，返回它的 raw（与 JSON-RPC id 同值）
async fn take_request(rx: &mut mpsc::Receiver<Frame>) -> String {
    let frame = rx.recv().await.expect("request frame");
    frame.header.route_id.clone().expect("raw Route-Id")
}

async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

#[test]
fn call_error_string_matches_the_handwritten_rpc() {
    let rpc_error = CallError::Rpc(RpcError {
        code: -32001,
        message: "Target not found".into(),
        data: Some(json!({ "hint": 1 })),
    });
    assert_eq!(
        call_error_string(&rpc_error, "#t"),
        "-32001: Target not found",
        "code 与 message 拍平成字符串，data 仍然丢弃"
    );
    assert_eq!(call_error_string(&CallError::Timeout, "#t"), "call timeout");
    assert_eq!(call_error_string(&CallError::Closed, "#t"), "call channel closed");
    assert_eq!(
        call_error_string(&CallError::NotReady, "#core-fs"),
        "send to #core-fs failed"
    );
    assert_eq!(call_error_string(&CallError::Cancelled, "#t"), "-32800: cancelled");
    // 本地解码失败不伪装成对端错误码（规范 D9）
    assert_eq!(
        call_error_string(&CallError::Decode("body is not a JSON-RPC response".into()), "#t"),
        "invalid response: body is not a JSON-RPC response"
    );
}

#[tokio::test]
async fn request_carries_same_id_and_raw_without_source() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 5);
    let id = {
        let frame = rx.recv().await.expect("request frame");
        let id = frame.header.route_id.clone().expect("raw Route-Id");
        assert!(id.starts_with("wtool-") && !id.contains(':'), "前缀是插件自己的，raw 不含冒号");
        assert_eq!(frame.header.target.as_deref(), Some("#core-fs"));
        assert_eq!(frame.header.source, None, "Source 由宿主的收帧循环注入，插件不设（规范 §4）");
        assert_eq!(frame.header.mode, None);
        // 键序：jsonrpc、id、method、params；id 与 raw 同值
        let text = String::from_utf8_lossy(&frame.body).into_owned();
        assert_eq!(
            text,
            format!("{{\"jsonrpc\":\"2.0\",\"id\":\"{id}\",\"method\":\"m\",\"params\":{{}}}}")
        );
        id
    };
    assert!(rpc.reply_for_test(&id, Ok(json!({ "content": "x" }))).await, "reply must hit the pending call");
    assert_eq!(call.await.unwrap(), Ok(json!({ "content": "x" })));
}

#[tokio::test]
async fn an_error_reply_sends_no_stray_cancel() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    let id = take_request(&mut rx).await;

    assert!(rpc.reply_for_test(&id, Err("-32001: Target not found".into())).await, "reply must hit the pending call");
    assert_eq!(call.await.unwrap(), Err("-32001: Target not found".into()));
    settle().await;
    // 错误终态也是终态：守卫解除，不再补发 cancel（规范 CA-4；water-tools 的 G6）
    assert!(rx.try_recv().is_err(), "no cancel after an error final");
}

#[tokio::test(start_paused = true)]
async fn timeout_reports_the_old_string_and_sends_one_cancel() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 2);
    let id = take_request(&mut rx).await;

    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(call.await.unwrap(), Err("call timeout".into()));
    let cancel = rx.recv().await.expect("cancel after timeout");
    assert_eq!(cancel.header.mode, Some(FrameMode::Cancel));
    assert_eq!(cancel.header.route_id.as_deref(), Some(id.as_str()));
    assert_eq!(cancel.header.target.as_deref(), Some("#core-fs"));
    settle().await;
    assert!(rx.try_recv().is_err(), "at most one cancel per call (规范 CA-5)");
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_means_unlimited() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 0);
    let id = take_request(&mut rx).await;

    tokio::time::advance(Duration::from_secs(24 * 60 * 60)).await;
    assert!(!call.is_finished(), "0 表示不限时（规范 TO-1，G8）");

    assert!(rpc.reply_for_test(&id, Ok(json!(1))).await, "reply must hit the pending call");
    assert_eq!(call.await.unwrap(), Ok(json!(1)));
}

#[tokio::test]
async fn dropping_the_caller_sends_one_cancel_frame() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    let id = take_request(&mut rx).await;

    call.abort();
    let cancel = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("cancel after drop")
        .expect("cancel frame");
    // future 被 drop 即取消：此前只有 water-tools 有 RAII 守卫（G7）
    assert_eq!(cancel.header.mode, Some(FrameMode::Cancel));
    assert_eq!(cancel.header.route_id.as_deref(), Some(id.as_str()));
    settle().await;
    assert!(rx.try_recv().is_err(), "at most one cancel per call");
}

#[tokio::test]
async fn disconnect_and_closed_channel_report_the_old_strings() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    let _ = take_request(&mut rx).await;
    rpc.on_disconnected();
    assert_eq!(call.await.unwrap(), Err("call channel closed".into()));
    // 断连不发 cancel（规范 LI-1）
    settle().await;
    assert!(rx.try_recv().is_err());

    drop(rx);
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    assert_eq!(
        call.await.unwrap(),
        Err("send to #core-fs failed".into()),
        "出站通道关闭：迁移前的 \"send to {{target}} failed\""
    );
}

#[tokio::test]
async fn a_terminal_with_a_mismatched_id_is_a_local_decode_error() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    let id = take_request(&mut rx).await;

    // raw 命中，但 Response id 与原请求不一致（规范 M-9、A3）
    let mut frame = Frame::with_route_id(&id, br#"{"jsonrpc":"2.0","id":"someone-else","result":1}"#.to_vec());
    frame.header.mode = Some(FrameMode::Final);
    rpc.on_frame(frame).await;
    let error = call.await.unwrap().unwrap_err();
    assert!(
        error.starts_with("invalid response: response id \"someone-else\" does not match request id"),
        "got {error}"
    );
}

#[tokio::test]
async fn cancelled_terminal_maps_to_the_cancelled_code() {
    let (rpc, mut rx) = setup();
    let call = spawn_call(rpc.clone(), "#core-fs", 30);
    let id = take_request(&mut rx).await;

    assert!(rpc.reply_for_test(&id, Err("-32800: cancelled".into())).await, "reply must hit the pending call");
    assert_eq!(call.await.unwrap(), Err("-32800: cancelled".into()));
}

#[tokio::test]
async fn notify_carries_notify_mode_and_no_id() {
    let (rpc, mut rx) = setup();
    rpc.notify("#water-session", "x/y", json!({ "a": 1 })).await.unwrap();

    let frame = rx.recv().await.expect("notification frame");
    assert_eq!(frame.header.mode, Some(FrameMode::Notify));
    assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
    assert_eq!(frame.header.route_id, None, "通知不登记路由（规范 NO-1）");
    assert_eq!(
        String::from_utf8_lossy(&frame.body),
        r#"{"jsonrpc":"2.0","method":"x/y","params":{"a":1}}"#
    );
}

#[tokio::test]
async fn test_reply_round_trips_error_strings() {
    let (rpc, mut rx) = setup();
    for (injected, expected) in [
        ("-32001: Target not found", "-32001: Target not found"),
        // 不符合 "{code}: {message}" 的字符串按 -32000 回
        ("boom", "-32000: boom"),
        ("a: b", "-32000: a: b"),
    ] {
        let call = spawn_call(rpc.clone(), "#core-fs", 30);
        let id = take_request(&mut rx).await;
        assert!(rpc.reply_for_test(&id, Err(injected.to_string())).await, "reply must hit the pending call");
        assert_eq!(call.await.unwrap(), Err(expected.to_string()));
    }
}

#[tokio::test]
async fn local_failures_are_injected_without_a_frame() {
    let (rpc, mut rx) = setup();
    for injected in ["call timeout", "call channel closed", "send to #core-fs failed"] {
        let call = spawn_call(rpc.clone(), "#core-fs", 30);
        let id = take_request(&mut rx).await;
        assert!(rpc.reply_for_test(&id, Err(injected.to_string())).await);
        assert_eq!(call.await.unwrap(), Err(injected.to_string()));
        // 与旧的挂起表接缝等价：本地失败不经帧，也不补发 cancel
        settle().await;
        assert!(rx.try_recv().is_err(), "no frame for an injected local failure");
    }
    // 已不在途的调用：返回 false
    assert!(!rpc.reply_for_test("nobody", Ok(json!(1))).await);
}
