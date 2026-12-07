//! wss TOFU 集成测试：对进程内自签 TLS WS 服务端做真实握手往返。
//!
//! 覆盖：未信任拒绝（事件携带指纹）→ set_pinned_fingerprint + retry 恢复 →
//! authorize 成功；错误 pin 拒绝后更正；fetch_salt 宽松模式免信任取盐。
//! （校验器纯逻辑矩阵见 src/tls.rs 单测，系统信任链路径由真实部署验证）

use futures::{SinkExt, StreamExt};
use melon_client::{fetch_salt_pinned, tls, AuthorizeCredentials, ClientConfig, Event, MelonClient};
use melon_protocol::{Codec, Frame, FrameHeader, Message};
use rcgen::generate_simple_self_signed;
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer, PrivateKeyDer};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::accept_async;
use tokio_util::codec::{Decoder, Encoder};

/// 测试用自签证书服务端：TLS accept → WS accept → 回应握手帧（prepare/authorize）
async fn spawn_selfsigned_ws_server() -> (String, String) {
    let cert = generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let der = cert.serialize_der().unwrap();
    let key = cert.serialize_private_key_der();
    let fingerprint = {
        use sha2::Digest;
        hex::encode(sha2::Sha256::digest(&der))
    };
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(der)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key)),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        // 串行接受多路连接（拒绝-重试-恢复路径会连多次）
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(tls_stream) = acceptor.accept(stream).await else { continue };
            let Ok(mut ws) = accept_async(tls_stream).await else { continue };
            while let Some(Ok(msg)) = ws.next().await {
                let bytes = match msg {
                    tokio_tungstenite::tungstenite::Message::Binary(b) => b,
                    tokio_tungstenite::tungstenite::Message::Text(t) => t.into_bytes(),
                    _ => continue,
                };
                let frame = match Codec.decode(&mut bytes::BytesMut::from(&bytes[..])) {
                    Ok(Some(f)) => f,
                    _ => continue,
                };
                let Ok(Message::Request(req)) = Message::from_bytes(&frame.body) else { continue };
                let resp = match req.method.as_str() {
                    "client/prepare" => Message::response_ok(
                        req.id,
                        json!({ "salt": "00".repeat(32) }),
                    ),
                    "client/authorize" => Message::response_ok(
                        req.id,
                        json!({ "routingId": "device-x", "token": "tok", "services": {} }),
                    ),
                    _ => Message::response_err(req.id, -32601, "method not found"),
                };
                let body = resp.to_bytes();
                let out = Frame {
                    header: FrameHeader { content_length: body.len() as u64, target: None, source: None, route_id: None, mode: None, extensions: Vec::new() },
                    body,
                    binary: None,
                };
                let mut buf = bytes::BytesMut::new();
                Codec.encode(out, &mut buf).unwrap();
                if ws.send(tokio_tungstenite::tungstenite::Message::Binary(buf.to_vec())).await.is_err() {
                    break;
                }
            }
        }
    });
    (format!("wss://{addr}/ws"), fingerprint)
}

fn device_cfg(url: &str, pin: Option<String>) -> ClientConfig {
    ClientConfig::new(url)
        .with_credentials(AuthorizeCredentials::device("device-x", "derived", "测试设备", "/tmp"))
        .with_pinned_fingerprint(pin)
}

/// 等待事件流出现目标事件（跳过无关事件；超时 panic 带上下文）
async fn next_event(events: &mut tokio::sync::mpsc::Receiver<Event>, want: &str) -> Event {
    let ev = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("等待事件超时")
        .expect("事件流不应关闭");
    let kind = match &ev {
        Event::Connected => "Connected",
        Event::Authorized { .. } => "Authorized",
        Event::AuthFailed { .. } => "AuthFailed",
        Event::Disconnected => "Disconnected",
        Event::TlsCertRejected { .. } => "TlsCertRejected",
        Event::Incoming { .. } => "Incoming",
        Event::Closed => "Closed",
    };
    assert_eq!(kind, want, "事件类型不符（实际 {kind}，期望 {want}）");
    ev
}

#[tokio::test]
async fn untrusted_selfsigned_rejects_with_fingerprint_then_trust_recovers() {
    let (url, fingerprint) = spawn_selfsigned_ws_server().await;

    // 1. 未 pin：连接拒绝，事件携带服务端证书真实指纹
    let cfg = device_cfg(&url, None);
    let (client, mut events) = MelonClient::connect(cfg);
    let ev = next_event(&mut events, "TlsCertRejected").await;
    let Event::TlsCertRejected { fingerprint: fp, host } = ev else { unreachable!() };
    assert_eq!(fp, fingerprint, "事件指纹须等于服务端证书 SHA-256");
    assert_eq!(host, "127.0.0.1");

    // 2. 挂起语义：拒绝后不产生 Disconnected 重连风暴（等 1.5 个退避周期仍无事件）
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), events.recv()).await.is_err(),
        "证书拒绝后应挂起，不应退避重连"
    );

    // 3. 人工信任（运行期更新 pin + retry）→ 同一客户端恢复并完成 authorize
    client.set_pinned_fingerprint(Some(fingerprint));
    client.retry();
    next_event(&mut events, "Connected").await;
    next_event(&mut events, "Authorized").await;
    // close 语义：先 Disconnected（断连清理路径）再 Closed（事件流终止）
    client.close().await;
    next_event(&mut events, "Disconnected").await;
    next_event(&mut events, "Closed").await;
}

#[tokio::test]
async fn wrong_pin_rejected_then_corrected_pin_recovers() {
    let (url, fingerprint) = spawn_selfsigned_ws_server().await;

    // 错误 pin：拒绝（CertChanged 场景的连接层形态）
    let cfg = device_cfg(&url, Some("00".repeat(32)));
    let (client, mut events) = MelonClient::connect(cfg);
    let Event::TlsCertRejected { fingerprint: fp, .. } =
        next_event(&mut events, "TlsCertRejected").await else { unreachable!() };
    assert_eq!(fp, fingerprint, "拒绝事件携带的是服务端当前指纹（供人工核对新证书）");

    // 更正 pin → 恢复
    client.set_pinned_fingerprint(Some(fingerprint));
    client.retry();
    next_event(&mut events, "Connected").await;
    next_event(&mut events, "Authorized").await;
    client.close().await;
}

#[tokio::test]
async fn fetch_salt_lenient_over_selfsigned_without_pin() {
    let (url, _fp) = spawn_selfsigned_ws_server().await;
    // 宽松模式：无 pin 也能取盐（salt 非机密；主连接仍由严格模式把守）
    let salt = fetch_salt_pinned(&url, "device-x", Duration::from_secs(5), None)
        .await
        .expect("宽松模式应能取盐");
    assert_eq!(salt, "00".repeat(32));
}

#[tokio::test]
async fn fingerprint_helper_matches_server_der() {
    // tls::fingerprint_hex 与测试侧独立计算的 sha256 一致（防实现自证自明）
    let (url, fingerprint) = spawn_selfsigned_ws_server().await;
    // 触发一次拒绝拿事件指纹与 rcgen 侧指纹对齐
    let cfg = device_cfg(&url, None);
    let (client, mut events) = MelonClient::connect(cfg);
    let Event::TlsCertRejected { fingerprint: fp, .. } =
        next_event(&mut events, "TlsCertRejected").await else { unreachable!() };
    assert_eq!(fp, fingerprint);
    client.close().await;
    // 模块导出指纹算法的存在性（供未来外部消费）
    let _ = tls::TofuTls::strict(None);
}
