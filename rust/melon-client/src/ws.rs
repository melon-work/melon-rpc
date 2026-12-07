//! melon-client 自带的 WS 连接适配层。
//!
//! 刻意不依赖 melon-transport（那是 melon-sys 内部的端点/Router 机制，设计上对外
//! 只暴露 melon-protocol）：此处仅做「一个 WS 二进制消息 = 一个 melon 帧」的薄适配，
//! 分帧编解码复用 melon-protocol::Codec，保证与本地 melon-sys 帧格式一致。
//!
//! 未公开的设计文档 §5 批次 1（读侧韧性）：
//! - TCP 层包 TouchStream 字节级刷新 last_read：recv() 在整条 WS 消息读完前
//!   不返回，消息级打点会让"收大消息期间"误累计读空闲判死（字节明明在到达）；
//! - [`WsConn::into_split`] 拆出读写两半 + 共享 last_read：写任务独立于读循环
//!   （大帧上行不再阻塞读与判死），watchdog 独立判死（不被任何读写挂起卡住）。

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::BytesMut;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{
    client_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream,
};
use tokio_util::codec::{Decoder, Encoder};

use crate::tls::{CertRejection, TofuTls};

/// 连接建立失败（区分证书拒绝：TOFU 待人工确认，重试无意义须挂起）
#[derive(Debug)]
pub(crate) enum ConnectError {
    /// 常规传输失败（不可达/超时/TLS 协议错误等）
    Transport(String),
    /// wss 证书未通过校验（未 pin 或 pin 不匹配且不在系统信任链）
    CertRejected(CertRejection),
}

impl ConnectError {
    /// 传输层字符串形态（fetch_salt 等一次性短连接错误路径用）
    pub(crate) fn into_transport_string(self) -> String {
        match self {
            ConnectError::Transport(m) => m,
            ConnectError::CertRejected(r) => {
                format!("证书未受信任（目标 {}，指纹 {}）", r.host, r.fingerprint)
            }
        }
    }
}

/// 字节级活性打点包装（未公开的设计文档 §5 批次 1，与服务端 TouchStream 同语义）：
/// poll_read 实际读到数据（TCP 层任何入站字节，含 TLS 记录与 WS 控制帧）
/// 即刷新 last_read——收大消息期间字节持续到达，连接就是活跃的。
struct TouchStream<S> {
    inner: S,
    last_read: Option<Arc<Mutex<Instant>>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for TouchStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let filled_before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > filled_before {
                    if let Some(last_read) = &this.last_read {
                        *last_read.lock().unwrap() = Instant::now();
                    }
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TouchStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, src)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

type WsStream = WebSocketStream<MaybeTlsStream<TouchStream<TcpStream>>>;

/// 读路径共享的活性时刻（TouchStream 字节级刷新，watchdog 读取判死）
pub(crate) type LastRead = Arc<Mutex<Instant>>;

pub struct WsConn {
    inner: WsStream,
    last_read: LastRead,
}

impl WsConn {
    /// 以客户端身份主动连接（出站，支持 ws:// 与 wss://）。
    ///
    /// TLS 策略：传入 `tls`（TOFU 校验器）时 wss 走其 pin/系统链判定，拒绝细节
    /// 可经 `ConnectError::CertRejected` 获取；不传时按系统信任链严格校验
    /// （无 pin 能力，拒绝按普通传输错误上报）。ws:// 不涉及 TLS，策略被忽略。
    ///
    /// 手动建 TCP（不经 connect_async 一站式入口）：TCP 层要包 TouchStream
    /// 做字节级活性打点（未公开的设计文档 §5 批次 1）——TLS 由 tungstenite 在打点层
    /// 之上包装，打点的是 TCP 字节（连接活性判断在 TCP 层即成立）。
    pub async fn connect(url: &str, tls: Option<&TofuTls>) -> Result<Self, ConnectError> {
        let default_policy;
        let policy = match tls {
            Some(t) => t,
            None => {
                default_policy = TofuTls::strict(None);
                &default_policy
            }
        };
        policy.begin_attempt();

        let transport_err = |e: String| match policy.take_rejection() {
            Some(rejection) => ConnectError::CertRejected(rejection),
            None => ConnectError::Transport(e),
        };

        let request = url
            .into_client_request()
            .map_err(|e| transport_err(e.to_string()))?;
        let uri = request.uri().clone();
        let scheme = uri.scheme_str().unwrap_or("ws").to_string();
        let host = uri
            .host()
            .ok_or_else(|| transport_err(format!("URL missing host: {}", url)))?
            .to_string();
        let port = uri.port_u16().unwrap_or(if scheme == "wss" { 443 } else { 80 });

        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| transport_err(e.to_string()))?;
        let last_read: LastRead = Arc::new(Mutex::new(Instant::now()));
        let stream = TouchStream {
            inner: tcp,
            last_read: Some(Arc::clone(&last_read)),
        };

        let connector = if scheme == "wss" {
            Some(Connector::Rustls(policy.client_config()))
        } else {
            None
        };
        let (inner, _resp) = client_async_tls_with_config(request, stream, None, connector)
            .await
            .map_err(|e| transport_err(e.to_string()))?;
        Ok(Self { inner, last_read })
    }

    /// 接收一个完整帧（未拆分的短连接便利路径，如 fetch_salt；长连接走 into_split）
    pub(crate) async fn recv(&mut self) -> Result<Option<Frame>, String> {
        loop {
            match self.inner.next().await {
                Some(Ok(Message::Binary(data))) => return decode_ws_message(data),
                Some(Ok(Message::Text(text))) => return decode_ws_message(text.into_bytes()),
                Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Err(e)) => return Err(e.to_string()),
                None => return Ok(None),
            }
        }
    }

    /// 发送一个完整帧（短连接便利路径）
    pub(crate) async fn send(&mut self, frame: Frame) -> Result<(), String> {
        let mut buf = BytesMut::new();
        Codec.encode(frame, &mut buf).map_err(|e| e.to_string())?;
        self.inner
            .send(Message::Binary(buf.to_vec()))
            .await
            .map_err(|e| e.to_string())
    }

    /// 优雅关闭（短连接便利路径）
    pub(crate) async fn close(&mut self) {
        let _ = self.inner.close(None).await;
    }

    /// 拆分为读写两半 + 共享活性句柄（未公开的设计文档 §5 批次 1）：
    /// 写半移入独立写任务（大帧上行不阻塞读），读半留在连接主循环，
    /// last_read 交给独立 watchdog 判死。
    pub(crate) fn into_split(self) -> (WsReadHalf, WsWriteHalf, LastRead) {
        let (sink, stream) = self.inner.split();
        (
            WsReadHalf { inner: stream },
            WsWriteHalf { inner: sink },
            self.last_read,
        )
    }
}

pub struct WsReadHalf {
    inner: SplitStream<WsStream>,
}

impl WsReadHalf {
    /// 接收一个完整帧；Ok(None) 表示连接关闭。
    /// 活性打点由 TouchStream 在字节层完成（大消息传输期间字节到达即活跃），
    /// 此处无需消息级打点。
    pub(crate) async fn recv(&mut self) -> Result<Option<Frame>, String> {
        loop {
            match self.inner.next().await {
                Some(Ok(Message::Binary(data))) => return decode_ws_message(data),
                Some(Ok(Message::Text(text))) => return decode_ws_message(text.into_bytes()),
                Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Err(e)) => return Err(e.to_string()),
                None => return Ok(None),
            }
        }
    }
}

pub struct WsWriteHalf {
    inner: SplitSink<WsStream, Message>,
}

impl WsWriteHalf {
    /// 发送 WS Ping 控制帧（keepalive 探测）。对端的 Pong 由 tungstenite
    /// 在读路径自动回复，无需调用方处理。
    pub(crate) async fn send_ping(&mut self) -> Result<(), String> {
        self.inner
            .send(Message::Ping(Vec::new()))
            .await
            .map_err(|e| e.to_string())
    }

    /// 发送一个完整帧（单条 WS 二进制消息）
    pub(crate) async fn send(&mut self, frame: Frame) -> Result<(), String> {
        let mut buf = BytesMut::new();
        Codec.encode(frame, &mut buf).map_err(|e| e.to_string())?;
        self.inner
            .send(Message::Binary(buf.to_vec()))
            .await
            .map_err(|e| e.to_string())
    }

    /// 优雅关闭
    pub(crate) async fn close(&mut self) {
        let _ = self.inner.close().await;
    }
}

fn decode_ws_message(data: Vec<u8>) -> Result<Option<Frame>, String> {
    let mut buf = BytesMut::from(&data[..]);
    match Codec.decode(&mut buf) {
        Ok(Some(frame)) => Ok(Some(frame)),
        Ok(None) => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}
