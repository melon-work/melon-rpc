//! melon-client：melon-sys 的 Rust 客户端连接层
//!
//! 提取 `melon-web/src/api/client.ts` 的连接层语义为 Rust crate，供 cloud-tunnel
//! （云端 / 本地双客户端）与移动端原生壳共用，保证帧格式与重连行为一致：
//!
//! - `Content-Length` LSP 风格分帧（复用 melon-protocol Codec）
//! - JSON-RPC 2.0 请求/响应 ID 匹配（pending map）
//! - 指数退避自动重连（1s 起步，30s 封顶）
//! - keepalive：周期 WS Ping 防中间层掐空闲连接 + 读空闲超时检出僵尸连接
//!   （静默网络死亡无 FIN/RST，不主动探测则假在线且永不重连）
//! - 重连后用缓存凭据自动 re-authorize（失败发 `Event::AuthFailed` 并断开重连）
//! - 入站 Request/Notification 以事件形式交给使用方处理
//! - `send_frame` 暴露原始帧发送（隧道定向转发用，不经 pending 匹配）
//! - wss TOFU 证书校验（自签云端：pin 指纹或系统信任链；拒绝时挂起等
//!   `set_pinned_fingerprint` + `retry` 人工确认后重试，绝不盲重试）

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use melon_protocol::entity::{ProvidesDecl, RequiresDecl};
use melon_protocol::{Frame, FrameHeader, FrameMode, Message};
use melon_rpc::{
    CallRequest, ChannelTransport, Inbound, NullParamsTransport, RpcConfig, RpcEndpoint, Transport,
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch, Mutex, Notify};
use tokio_util::sync::CancellationToken;

mod ws;

pub mod error;
pub mod tls;
pub use error::{ClientError, RpcError};
pub use tls::TofuTls;

/// 客户端配置
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// WS 地址（ws:// 或 wss://）
    pub url: String,
    /// 鉴权凭据：设置后每次（重）连成功即自动 authorize，成功后才对外标记 ready
    pub credentials: Option<AuthorizeCredentials>,
    pub initial_reconnect_delay: Duration,
    pub max_reconnect_delay: Duration,
    /// 单次 WS 连接建立超时（默认 10s，避免对不可达地址挂数十秒）
    pub connect_timeout: Duration,
    /// call() 在未 ready 时等待自动 re-authorize 的窗口（默认 10s）
    pub ready_timeout: Duration,
    /// authorize 应答等待超时（默认 15s，须短于服务端未授权连接踢出窗口）。
    /// WS 建连成功但授权应答不到达（服务端 auth 层挂起/中间层吞帧/应答路由
    /// 丢失）时，无此超时 rx.await 永久挂起且连接被 Ping/Pong 保活判活——
    /// 使用方状态机死锁在 Connecting（2026-11-09 21.3 tunnel 排查确认的弱点）。
    /// 超时 kick 断开走统一退避重连，每轮重连重发 authorize
    pub authorize_timeout: Duration,
    /// keepalive：Ping 发送间隔（默认 20s）。需小于链路中间层空闲超时
    /// （如 nginx proxy_read_timeout 600s）——持续心跳流量可防中间层掐空闲连接。
    pub ping_interval: Duration,
    /// keepalive：连续这么久未读到任何数据（含自动 Pong）即判定对端死亡，
    /// 主动断开走退避重连（默认 60s = 3 个 ping 周期）。网络静默死亡
    /// （休眠唤醒/换网/NAT 失效）不会有 FIN/RST 送达，只能靠此超时检出——
    /// 否则连接僵尸化：状态假在线且永不重连（2026-09-10 tunnel 云端连接事故根因）。
    pub idle_timeout: Duration,
    /// wss TOFU：已信任的服务端证书 SHA-256 指纹（hex）。运行期可经
    /// `MelonClient::set_pinned_fingerprint` 更新（trustCert 免重建连接）
    pub pinned_fingerprint: Option<String>,
    /// 原始帧模式（隧道类中继用）：send_frame 直发的调用不建 pending，其响应帧
    /// （Route-Id 非本客户端 pending 域）不从事件流吞掉，改以 Incoming 透传给
    /// 使用方做帧级转发（架构 09 批次3 双向流式核心前提）。缺省 false。
    pub raw_frame_mode: bool,
    /// 单次 call/call_binary 的等待超时（缺省 Some(30s)，None = 不限）。
    /// 响应丢失/错误帧不可关联时不永久挂起；长任务调用方应显式设 None
    /// 或足够大的值（未公开的设计文档 §4.1：调用方等待超时归调用方 SDK）
    pub call_timeout: Option<Duration>,
}

impl ClientConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            credentials: None,
            initial_reconnect_delay: Duration::from_millis(1000),
            max_reconnect_delay: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            ready_timeout: Duration::from_secs(10),
            authorize_timeout: Duration::from_secs(15),
            ping_interval: Duration::from_secs(20),
            idle_timeout: Duration::from_secs(60),
            pinned_fingerprint: None,
            raw_frame_mode: false,
            call_timeout: Some(Duration::from_secs(30)),
        }
    }

    pub fn with_credentials(mut self, credentials: AuthorizeCredentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// wss TOFU：设置已信任指纹（Some=信任，None=未信任/清除）
    pub fn with_pinned_fingerprint(mut self, fingerprint: Option<String>) -> Self {
        self.pinned_fingerprint = fingerprint;
        self
    }
}

/// authorize 凭据（client/authorize params 的强类型形态）。
/// 阶段 13 起 `secret` 字段语义为 **PBKDF2 派生值**（hex 字符串）——
/// 旧 `password` 明文字段已被服务端拒绝（-32602），调用方须先
/// `fetch_salt` 取实例 salt 再 `derive_secret` 派生。
#[derive(Debug, Clone)]
pub struct AuthorizeCredentials {
    pub username: String,
    /// 派生值（PBKDF2-HMAC-SHA256 hex；由 fetch_salt + derive_secret 得到）
    pub secret: String,
    pub name: String,
    /// 自我声明里的实体版本（统一版本模型 §7.1）。可选：缺省不带这个字段，由调用方经
    /// [`with_version`](Self::with_version) 传入自己的版本——这是插件自己的版本，
    /// 不是本库的常量（以前这里写死 `0.1.0`，tunnel 上报的实体版本因此是库里的常量）。
    pub version: Option<String>,
    pub category: Vec<String>,
    pub attributes: Value,
    pub provides: ProvidesDecl,
    /// 依赖声明（§4.3 RequiresDecl，target 主键；§4.6 仅作登录对账输入，不授权）
    pub requires: Vec<RequiresDecl>,
}

impl AuthorizeCredentials {
    /// 普通用户身份（移动端）。`secret` 参数为派生值（非明文密码）
    pub fn user(username: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            secret: secret.into(),
            name: String::new(),
            version: None,
            category: vec!["user".into()],
            attributes: json!({}),
            provides: ProvidesDecl::default(),
            requires: vec![],
        }
    }

    /// 设备身份（cloud-tunnel 云端连接）。`secret` 参数为派生值（非明文密码）
    pub fn device(
        username: impl Into<String>,
        secret: impl Into<String>,
        device_name: impl Into<String>,
        root_path: impl Into<String>,
    ) -> Self {
        Self {
            username: username.into(),
            secret: secret.into(),
            name: String::new(),
            version: None,
            category: vec!["device".into()],
            attributes: json!({
                "deviceName": device_name.into(),
                "rootPath": root_path.into(),
            }),
            provides: ProvidesDecl::default(),
            requires: vec![],
        }
    }

    /// 设置自我声明里的实体版本。调用方传自己的版本（插件取 `env!("CARGO_PKG_VERSION")`）
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn to_params(&self) -> Value {
        let mut params = json!({
            "username": self.username,
            "secret": self.secret,
            "name": if self.name.is_empty() { self.username.clone() } else { self.name.clone() },
            "category": self.category,
            "attributes": self.attributes,
            "provides": self.provides,
            "requires": self.requires,
            // 未公开的设计文档 §4.4：协议版本随握手交换，仅提示不裁决
            "protocolVersion": melon_protocol::PROTOCOL_VERSION,
        });
        // 实体版本是可选字段：没有设置就不带
        if let Some(version) = &self.version {
            params["version"] = json!(version);
        }
        params
    }
}

// ── 派生认证（阶段 13）──

/// PBKDF2 派生迭代次数（拍板：210,000 次，烧入 golden vector 后不再改）。
/// 本 crate 是派生常量的第四处实现（TS 前端 passwordKdf.ts / plugin-user /
/// Python test-tools 之外），一致性由 `test-tools/kdf-vector.json`
/// golden vector 单测锁定——任何一端改常量必有一端红灯。
pub const KDF_ITERATIONS: u32 = 210_000;
/// 派生值长度（字节）
pub const KDF_DKLEN: usize = 32;

/// PBKDF2-HMAC-SHA256(password, salt) → 派生值 hex（64 字符）。
/// salt 与输出统一 hex 字符串形态（与 TS / Python 端同构，线上不出现明文密码）。
/// salt 必须为合法 hex（`fetch_salt` 返回值恒满足），非法输入视为编程错误 panic。
pub fn derive_secret(password: &str, salt_hex: &str) -> String {
    let salt = hex::decode(salt_hex).unwrap_or_else(|e| panic!("salt hex decode failed: {e}"));
    let mut out = vec![0u8; KDF_DKLEN];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), &salt, KDF_ITERATIONS, &mut out);
    hex::encode(out)
}

/// 一次性短连接取实例 salt：发普通请求形态的 `client/prepare {username}` 握手帧
/// （Target=#host、raw=0），按 JSON-RPC id 匹配响应，取 salt 后即关。供 cloud-tunnel
/// setConfig 等配置期派生使用，不建立完整客户端连接（无重连 / 事件流开销）。
pub async fn fetch_salt(
    url: &str,
    username: &str,
    timeout: Duration,
) -> Result<String, ClientError> {
    fetch_salt_pinned(url, username, timeout, None).await
}

/// fetch_salt 的 TOFU 变体：`pinned` 为已信任指纹时优先匹配。
///
/// TLS 策略为宽松模式（pin/系统链均不满足仍放行，见 tls.rs 模块注释）：salt 是
/// 协议层公开值（prepare 无需认证），伪造 salt 仅导致派生值错误 → 登录失败
/// （fail-closed），不构成泄密；主连接仍由严格模式把守。新设备首配（尚无 pin）
/// 不会被"先信任证书才能取 salt"的鸡生蛋问题卡死。
pub async fn fetch_salt_pinned(
    url: &str,
    username: &str,
    timeout: Duration,
    pinned: Option<&str>,
) -> Result<String, ClientError> {
    let tls = TofuTls::lenient_salt(pinned.map(String::from));
    tokio::time::timeout(timeout, async {
        let mut conn = ws::WsConn::connect(url, Some(&tls))
            .await
            .map_err(|e| ClientError::Transport(e.into_transport_string()))?;
        // 握手只改变处理路径，不改变普通请求帧形态；Source 仍由客户端留空。
        let body = Message::request_with_id(
            "client/prepare",
            json!({ "username": username }),
            Value::from(0u64),
        )
        .to_bytes();
        conn.send(Frame {
            header: FrameHeader {
                content_length: body.len() as u64,
                target: Some("#host".to_owned()),
                source: None,
                route_id: Some("0".to_owned()),
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        })
        .await
        .map_err(ClientError::Transport)?;

        let salt = loop {
            let frame = conn
                .recv()
                .await
                .map_err(ClientError::Transport)?
                .ok_or(ClientError::ConnectionClosed)?;
            let message = Message::from_bytes(&frame.body)
                .map_err(|e| ClientError::Protocol(e.to_string()))?;
            let Message::Response(resp) = message else {
                // 握手期不应收到通知/请求；容忍迟到帧，继续等匹配响应
                continue;
            };
            if resp.id.as_u64() != Some(0) {
                continue; // 无关响应（不应发生）：跳过
            }
            if let Some(err) = resp.error {
                return Err(ClientError::Rpc(RpcError {
                    code: err.code,
                    message: err.message,
                    data: err.data,
                }));
            }
            // salt 合法性（非空且为合法 hex）在此把关：保证 derive_secret 不会
            // 因服务端异常数据 panic
            break resp
                .result
                .and_then(|r| r.get("salt").and_then(|v| v.as_str()).map(String::from))
                .filter(|s| !s.is_empty() && hex::decode(s).is_ok())
                .ok_or_else(|| {
                    ClientError::Protocol("prepare response missing valid salt".into())
                })?;
        };
        conn.close().await;
        Ok(salt)
    })
    .await
    .map_err(|_| {
        ClientError::Transport(format!(
            "fetch salt from {} timed out after {:?}",
            url, timeout
        ))
    })?
}

/// 连接层对外事件
#[derive(Debug)]
pub enum Event {
    /// WS 连接建立（尚未 authorize）
    Connected,
    /// authorize 成功（凭据存在时每次重连成功后发一次）
    Authorized { routing_id: String },
    /// authorize 失败（自动 re-authorize 与手动 authorize 均会发出）；
    /// 自动路径下连接将被断开，由重连退避接管
    AuthFailed { code: i64, message: String },
    /// 连接断开（即将按退避策略自动重连）
    Disconnected,
    /// wss 证书未通过校验（未 pin / pin 不匹配且不在系统信任链）。
    /// 客户端已**挂起不再自动重试**——证书问题重试无意义，须使用方确认后
    /// `set_pinned_fingerprint(Some(指纹))` + `retry()` 恢复（或 close 放弃）
    TlsCertRejected { fingerprint: String, host: String },
    /// 入站 Request 或 Notification（非本连接 pending 响应）
    Incoming { frame: Frame, message: Message },
    /// 客户端已关闭（主动 close、事件流被 drop 或配置了不重连），事件流终止
    Closed,
}

/// 内部共享状态
struct Inner {
    /// 原始帧直发通道（`send_frame` 不经 `NullParamsTransport`，保持透传帧逐字节不变）
    out_tx: mpsc::Sender<Frame>,
    /// 共享 RPC 核心端点（规范 `未公开的设计文档` §4 C 行）：
    /// 调用侧 pending 表、超时与 cancel 守卫、入站 Response 关联由核心承担；
    /// 响应侧便利层关闭（规范 RE-10），未命中帧交回适配层按 `raw_frame_mode` 分发。
    rpc: RpcEndpoint,
    /// 请求 id / raw 递增计数器，重连不重置（规范 LI-3）
    id_counter: AtomicU64,
    /// ready = 已连接且（若配置凭据）authorize 成功
    ready_tx: watch::Sender<bool>,
    ready_rx: watch::Receiver<bool>,
    /// run_loop 退出即置 true（sender 由 run_loop 持有，任务结束 drop 后
    /// changed() 报错兜底），wait_ready/call 据此感知关闭而非永久挂起
    closed_rx: watch::Receiver<bool>,
    connected: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    /// 强制断开当前连接（authorize 失败后让重连退避接管）
    kick: Notify,
    /// TOFU 证书拒绝后的恢复信号（trustCert 后 retry() 唤醒挂起的连接循环）
    resume: Notify,
    /// wss TOFU 校验器（pin 运行期可更新；ws:// 不使用）
    tls: TofuTls,
    routing_id: Mutex<Option<String>>,
    /// 事件流（run_loop 与 authorize 等句柄方法共用，发送失败 = 使用方已 drop）
    event_tx: mpsc::Sender<Event>,
    ready_timeout: Duration,
    authorize_timeout: Duration,
    call_timeout: Option<Duration>,
    raw_frame_mode: bool,
}

impl Inner {
    /// 发送事件；返回 false 表示事件流已被使用方 drop（按约定应关闭连接）
    async fn emit(&self, ev: Event) -> bool {
        self.event_tx.send(ev).await.is_ok()
    }
}

/// 客户端句柄（clone 共享同一连接任务）
#[derive(Clone)]
pub struct MelonClient {
    inner: Arc<Inner>,
}

impl MelonClient {
    /// 建立连接并启动事件循环（后台 tokio 任务，含自动重连）
    ///
    /// 返回 (句柄, 事件流)。事件流被 drop 后连接自动关闭。
    pub fn connect(config: ClientConfig) -> (Self, mpsc::Receiver<Event>) {
        let (out_tx, out_rx) = mpsc::channel(256);
        let (event_tx, event_rx) = mpsc::channel(256);
        let (ready_tx, ready_rx) = watch::channel(false);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (closed_tx, closed_rx) = watch::channel(false);

        let rpc = build_rpc(ChannelTransport::new(out_tx.clone()), config.call_timeout);
        let inner = Arc::new(Inner {
            out_tx,
            rpc,
            id_counter: AtomicU64::new(0),
            ready_tx,
            ready_rx,
            closed_rx,
            connected: AtomicBool::new(false),
            shutdown_tx,
            kick: Notify::new(),
            resume: Notify::new(),
            tls: TofuTls::strict(config.pinned_fingerprint.clone()),
            routing_id: Mutex::new(None),
            event_tx,
            ready_timeout: config.ready_timeout,
            authorize_timeout: config.authorize_timeout,
            call_timeout: config.call_timeout,
            raw_frame_mode: config.raw_frame_mode,
        });

        tokio::spawn(run_loop(
            Arc::clone(&inner),
            config,
            out_rx,
            shutdown_rx,
            closed_tx,
        ));

        (Self { inner }, event_rx)
    }

    /// 底层 WS 是否已连接（不含 authorize 语义；完整就绪判定见 is_ready）
    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::SeqCst)
    }

    /// 是否已连接且（若配置凭据）authorize 成功
    pub fn is_ready(&self) -> bool {
        *self.inner.ready_rx.borrow()
    }

    /// authorize 成功后服务端分配的 routing_id（本端 Source 身份）
    pub async fn routing_id(&self) -> Option<String> {
        self.inner.routing_id.lock().await.clone()
    }

    /// 等待 ready（连接 + 可选 authorize 完成）；客户端关闭时返回 Err(Closed)
    pub async fn wait_ready(&self) -> Result<(), ClientError> {
        let mut ready = self.inner.ready_rx.clone();
        let mut closed = self.inner.closed_rx.clone();
        loop {
            if *ready.borrow() {
                return Ok(());
            }
            if *closed.borrow() {
                return Err(ClientError::Closed);
            }
            tokio::select! {
                // ready_tx 存于 Inner 不会 drop；报错仅在异常场景出现，按关闭处理
                r = ready.changed() => if r.is_err() { return Err(ClientError::Closed); },
                r = closed.changed() => if r.is_err() || *closed.borrow() { return Err(ClientError::Closed); },
            }
        }
    }

    /// 发起 JSON-RPC 请求并等待响应
    ///
    /// 未 ready 且配置了凭据时，先等待自动 re-authorize 完成（对齐 TS 客户端语义，
    /// 避免触发后端未授权断连死循环）。
    pub async fn call(
        &self,
        target: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, ClientError> {
        let (value, _) = self
            .call_binary(target, method, params, bytes::Bytes::new())
            .await?;
        Ok(value)
    }

    /// 发起携带帧尾裸数据的 JSON-RPC 请求并等待响应（未公开的设计文档 §4：
    /// 请求帧附 binary（如 fs/uploadChunk 的分块字节），响应交付
    /// `(result, binary)`（如 fs/readChunk 的文件字节））。
    /// 空 binary 等价普通 [`call`](Self::call)。
    pub async fn call_binary(
        &self,
        target: &str,
        method: &str,
        params: Value,
        binary: bytes::Bytes,
    ) -> Result<(Value, Option<bytes::Bytes>), ClientError> {
        if !self.is_ready() {
            // 给自动 re-authorize 一个窗口；连接彻底不可用时由发送路径报错
            self.wait_ready_window().await;
            if !self.is_ready() {
                return Err(ClientError::NotReady);
            }
        }
        self.call_nowait_auth(target, method, params, binary, self.inner.call_timeout)
            .await
    }

    /// 在 ready_timeout 窗口内等待 ready 或关闭（返回后由调用方再判 is_ready）
    async fn wait_ready_window(&self) {
        let mut ready = self.inner.ready_rx.clone();
        let mut closed = self.inner.closed_rx.clone();
        let _ = tokio::time::timeout(self.inner.ready_timeout, async {
            loop {
                if *ready.borrow() || *closed.borrow() {
                    break;
                }
                tokio::select! {
                    r = ready.changed() => if r.is_err() { break },
                    r = closed.changed() => if r.is_err() || *closed.borrow() { break },
                }
            }
        })
        .await;
    }

    /// 发请求不等待 ready（authorize 自身走这条路径）。
    /// timeout：Some 时对等待施加单次调用超时（超时清 pending 并报 CallTimeout，
    /// 防响应丢失时永久挂起）；authorize 外层已有 authorize_timeout，传 None。
    async fn call_nowait_auth(
        &self,
        target: &str,
        method: &str,
        params: Value,
        binary: bytes::Bytes,
        timeout: Option<Duration>,
    ) -> Result<(Value, Option<bytes::Bytes>), ClientError> {
        // 长调用形态（未公开的设计文档 §5 / 规范 ID-1、ID-5）：十进制字符串 id 与 raw 同值同形，
        // 计数器跨重连不重置（规范 LI-3）。
        let raw = self
            .inner
            .id_counter
            .fetch_add(1, Ordering::SeqCst)
            .to_string();
        let request = CallRequest {
            target: target.to_string(),
            method: method.to_string(),
            params,
            id: raw.clone(),
            raw: Some(raw),
            timeout,
            binary: (!binary.is_empty()).then_some(binary),
        };
        let future = self.inner.rpc.call_with(request).map_err(map_call_error)?;
        match future.await {
            Ok(output) => Ok((output.result, output.binary)),
            Err(error) => Err(map_call_error(error)),
        }
    }

    /// 发送通知（无 id，不等响应）
    pub async fn notify(
        &self,
        target: &str,
        method: &str,
        params: Value,
    ) -> Result<(), ClientError> {
        self.inner
            .rpc
            .notify(target, method, params)
            .await
            .map_err(|_| ClientError::NotReady)
    }

    /// 发送原始帧（隧道定向转发用：透传 Request/Notification/Response，不经 pending）
    pub async fn send_frame(&self, frame: Frame) -> Result<(), ClientError> {
        self.inner
            .out_tx
            .send(frame)
            .await
            .map_err(|_| ClientError::NotReady)
    }

    /// 主动关闭（清除凭据语义由使用方自行决定是否重建客户端）
    pub async fn close(&self) {
        let _ = self.inner.shutdown_tx.send(true);
    }

    /// wss TOFU：运行期更新已信任指纹（Some=信任/换信任对象，None=清除信任）。
    /// 仅更新校验器状态；挂起的连接循环须再调 `retry()` 唤醒重试
    pub fn set_pinned_fingerprint(&self, fingerprint: Option<String>) {
        self.inner.tls.set_pinned(fingerprint);
    }

    /// 唤醒因证书拒绝而挂起的连接循环（配合 `set_pinned_fingerprint` 使用；
    /// 对正常退避中的连接调用会提前触发一次重连，无害）
    pub fn retry(&self) {
        self.inner.resume.notify_one();
    }

    /// authorize（首次登录调用；配置了凭据时重连自动走同一路径）
    pub async fn authorize(
        &self,
        credentials: &AuthorizeCredentials,
    ) -> Result<Value, ClientError> {
        self.inner.ready_tx.send(false).ok();
        let result = match tokio::time::timeout(
            self.inner.authorize_timeout,
            self.call_nowait_auth(
                "#host",
                "client/authorize",
                credentials.to_params(),
                bytes::Bytes::new(),
                None, // authorize 外层已有 authorize_timeout 包裹
            ),
        )
        .await
        {
            Ok(Ok((r, _))) => r,
            // authorize 无应答兜底：WS 已通而授权应答不到达（服务端 auth 层挂起 /
            // 中间层建立连接后吞帧 / 应答路由丢失被静默丢弃）时 rx.await 永久
            // 挂起，且连接被 Ping/Pong 保活判活——使用方状态机死锁在 Connecting、
            // 绑定者拉取等 Authorized 后置动作永不发生（2026-11-09 21.3 tunnel
            // 排查中确认的潜在弱点）。超时按连接不可用处理：kick 断开本连接
            // （断连清理发 Disconnected），统一退避重连——每轮重连重发 authorize。
            // 注意不发 AuthFailed：那是凭据被拒语义，会误导排查方向。
            Err(_elapsed) => {
                tracing::error!(
                    "[melon-client] authorize response not received within {:?}, kicking connection for retry",
                    self.inner.authorize_timeout
                );
                self.inner.kick.notify_one();
                return Err(ClientError::ConnectionClosed);
            }
            Ok(Err(e)) => {
                // 鉴权失败对使用方可见（自动 re-authorize 路径无调用方接收错误）
                let (code, message) = match &e {
                    ClientError::Rpc(r) => (r.code, r.message.clone()),
                    other => (-32000, other.to_string()),
                };
                let _ = self.inner.emit(Event::AuthFailed { code, message }).await;
                return Err(e);
            }
        };
        if let Some(rid) = result.get("routingId").and_then(|v| v.as_str()) {
            *self.inner.routing_id.lock().await = Some(rid.to_string());
        }
        self.inner.ready_tx.send(true).ok();
        Ok(result)
    }
}

/// 连接主循环：连接 → （可选）authorize → 收发 → 断开 → 退避重连
async fn run_loop(
    inner: Arc<Inner>,
    config: ClientConfig,
    mut out_rx: mpsc::Receiver<Frame>,
    mut shutdown_rx: watch::Receiver<bool>,
    closed_tx: watch::Sender<bool>,
) {
    let mut delay = config.initial_reconnect_delay;

    'outer: loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut conn = match connect_with_timeout(&inner, &config).await {
            Ok(c) => c,
            Err(ws::ConnectError::CertRejected(rejection)) => {
                // TOFU：证书未通过校验，重试无意义——发事件给使用方（cloud-tunnel
                // 状态机挂起等 trustCert），本循环挂起等 resume / shutdown
                tracing::warn!(
                    "[melon-client] TLS certificate rejected (fp={}, host={}); awaiting manual trust",
                    rejection.fingerprint,
                    rejection.host
                );
                if !inner
                    .emit(Event::TlsCertRejected {
                        fingerprint: rejection.fingerprint,
                        host: rejection.host,
                    })
                    .await
                {
                    break; // 事件流已被 drop：按文档约定关闭连接
                }
                tokio::select! {
                    // 人工信任后恢复：退避复位，立即重试
                    _ = inner.resume.notified() => {
                        delay = config.initial_reconnect_delay;
                        continue;
                    }
                    _ = shutdown_rx.changed() => break,
                }
            }
            Err(ws::ConnectError::Transport(e)) => {
                tracing::warn!("[melon-client] connect failed: {}", e);
                if !inner.emit(Event::Disconnected).await {
                    break; // 事件流已被 drop：按文档约定关闭连接
                }
                tokio::select! {
                    _ = sleep_step(&mut delay, &config) => continue,
                    _ = shutdown_rx.changed() => break,
                }
            }
        };

        tracing::info!("[melon-client] connected to {}", config.url);
        delay = config.initial_reconnect_delay;
        inner.connected.store(true, Ordering::SeqCst);
        // 清除上一连接遗留的 kick 许可（Notify 存储语义）：authorize 失败时主循环
        // 可能已退出、notify_one 的许可无人消费；不清除则本连接首个 select 被
        // 旧许可立即击断——重连连环瞬断且永不恢复（真机隧道连接级失败后触发）。
        // kick 只表达"断开当前连接"的过期意图，对新连接必然无效。
        while futures::FutureExt::now_or_never(inner.kick.notified()).is_some() {}
        if !inner.emit(Event::Connected).await {
            break; // 事件流已被 drop：按文档约定关闭连接
        }
        let _ = inner.ready_tx.send(config.credentials.is_none());

        // 凭据存在：连接建立后自动 authorize（首次与重连一致）。
        // 必须在独立任务中执行——authorize 要等响应，而响应由下方 select 循环读取，
        // 在本循环内同步 await 会自死锁。
        if let Some(cred) = config.credentials.clone() {
            let client = MelonClient {
                inner: Arc::clone(&inner),
            };
            tokio::spawn(async move {
                match client.authorize(&cred).await {
                    Ok(result) => {
                        let rid = result
                            .get("routingId")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        // 事件流已被 drop：按文档约定关闭整个客户端
                        if !client
                            .inner
                            .emit(Event::Authorized { routing_id: rid })
                            .await
                        {
                            client.close().await;
                        }
                    }
                    Err(e) => {
                        // AuthFailed 事件已由 authorize() 内部发出；
                        // 主动断开当前连接，走统一断连清理后按退避重连
                        tracing::error!("[melon-client] re-authorize failed: {}", e);
                        client.inner.kick.notify_one();
                    }
                }
            });
        }

        // 连接级任务编排（未公开的设计文档 §5 批次 1：读侧韧性三件套）：
        // - writer：独立写任务持有写半与 out_rx——大帧上行的 send 挂起不再
        //   阻塞读循环与判死（旧实现在本循环 select 内 send，写大帧期间
        //   不读不发 Ping，60s 空闲误判死 + 在途请求全 fail）；
        // - watchdog：读空闲判死（TouchStream 字节级 last_read，独立任务
        //   周期检查——收大消息挂起 recv 也不停摆）；
        // - 本循环只读：shutdown/kick/recv 三分支。
        // 三者经 kick 汇聚断连：writer 写错误、watchdog 判死都 kick 本循环，
        // 走统一断连清理 + 退避重连。
        let (mut read_half, write_half, last_read) = conn.into_split();
        let conn_cancel = CancellationToken::new();
        let writer_handle = tokio::spawn(writer_task(
            write_half,
            out_rx,
            conn_cancel.child_token(),
            Arc::clone(&inner),
            config.ping_interval,
        ));
        let _watchdog_handle = tokio::spawn(watchdog_task(
            last_read,
            config.idle_timeout,
            config.ping_interval,
            conn_cancel.child_token(),
            Arc::clone(&inner),
        ));
        loop {
            let frame = tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() { break; } else { continue; }
                }
                // authorize 失败 / watchdog 判死 / writer 写错误：强制断开本连接
                //（走断连清理 + 退避重连）
                _ = inner.kick.notified() => break,
                r = read_half.recv() => match r {
                    Ok(Some(f)) => f,
                    Ok(None) => break,
                    Err(e) => {
                        tracing::debug!("[melon-client] recv error: {}", e);
                        break;
                    }
                },
            };
            if let Some(ev) =
                dispatch_inbound_frame(&inner.rpc, frame, inner.raw_frame_mode).await
            {
                if !inner.emit(ev).await {
                    break 'outer; // 事件流已被 drop：按文档约定关闭连接
                }
            }
        }

        // 连接断开：停 writer/watchdog（writer 退出前限时优雅关闭——对端网络
        // 彻底死亡时 close 挂 TCP 重传分钟级，拖住重连，1s 后放弃 drop），
        // 从 writer 归还 out_rx 供重连复用；失败所有 pending，丢弃滞留未发出
        // 的帧（避免跨重连请求重影）。
        conn_cancel.cancel();
        out_rx = writer_handle
            .await
            .expect("[melon-client] writer task panicked");
        inner.connected.store(false, Ordering::SeqCst);
        let _ = inner.ready_tx.send(false);
        inner.rpc.on_disconnected();
        while out_rx.try_recv().is_ok() {}
        if !inner.emit(Event::Disconnected).await {
            break; // 事件流已被 drop：按文档约定关闭连接
        }

        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            _ = sleep_step(&mut delay, &config) => continue,
            _ = shutdown_rx.changed() => break,
        }
    }

    // 终态清理：失败所有滞留 pending，唤醒 wait_ready 等等待方，发 Closed
    inner.connected.store(false, Ordering::SeqCst);
    let _ = inner.ready_tx.send(false);
    inner.rpc.on_disconnected();
    let _ = closed_tx.send(true);
    let _ = inner.emit(Event::Closed).await;
}

/// 独立写任务（未公开的设计文档 §5 批次 1）：持有写半与 out_rx，写大帧挂起时只有
/// 本任务停摆（Ping 暂发可接受——判死由 watchdog 独立承担，且大帧字节流
/// 本身就是接收方的活性证明），读循环与判死不受影响。写失败 kick 读循环
/// 走统一断连清理。退出前限时优雅关闭，并归还 out_rx 供重连循环复用
///（断开期间到达的帧滞留 channel，由断开清理统一丢弃防跨重连重影）。
async fn writer_task(
    mut w: ws::WsWriteHalf,
    mut out_rx: mpsc::Receiver<Frame>,
    cancel: CancellationToken,
    inner: Arc<Inner>,
    ping_interval: Duration,
) -> mpsc::Receiver<Frame> {
    let mut ping_tick = tokio::time::interval(ping_interval);
    ping_tick.tick().await; // interval 首拍立即到期，消耗掉避免连接刚建立就发 Ping
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = ping_tick.tick() => {
                if w.send_ping().await.is_err() {
                    // 写失败（连接死）：kick 读循环走统一断连清理
                    inner.kick.notify_one();
                    break;
                }
            }
            out = out_rx.recv() => match out {
                Some(frame) => {
                    if w.send(frame).await.is_err() {
                        inner.kick.notify_one();
                        break;
                    }
                }
                // out_tx 存于 Inner 与 run_loop 同生共死，实际不可达；保留兜底
                None => break,
            },
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(1), w.close()).await;
    out_rx
}

/// 读空闲判死 watchdog（未公开的设计文档 §5 批次 1）：独立任务周期检查字节级
/// last_read（TouchStream 刷新），不被收大消息（recv 挂起）或写大帧
///（writer 挂起）卡住——静默死亡（拔线/NAT 失效，无 FIN/RST）不探测则
/// 僵尸连接假在线。判死即 kick 读循环，走统一断连清理 + 退避重连。
async fn watchdog_task(
    last_read: ws::LastRead,
    idle_timeout: Duration,
    check_interval: Duration,
    cancel: CancellationToken,
    inner: Arc<Inner>,
) {
    let mut tick = tokio::time::interval(check_interval);
    tick.tick().await; // 首拍立即到期，消耗掉
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tick.tick() => {
                let idle = last_read.lock().unwrap().elapsed();
                if idle > idle_timeout {
                    tracing::warn!(
                        "[melon-client] no data from peer for {:?} (idle timeout {:?}), treating connection as dead",
                        idle,
                        idle_timeout
                    );
                    inner.kick.notify_one();
                    return;
                }
            }
        }
    }
}

/// 带超时地建立 WS 连接（避免对不可达地址挂数十秒）。
/// TLS 策略取 Inner 的 TOFU 校验器（pin 运行期可更新，重连时读最新值）
async fn connect_with_timeout(
    inner: &Inner,
    config: &ClientConfig,
) -> Result<ws::WsConn, ws::ConnectError> {
    let tls = &inner.tls;
    match tokio::time::timeout(
        config.connect_timeout,
        ws::WsConn::connect(&config.url, Some(tls)),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => Err(ws::ConnectError::Transport(format!(
            "connect to {} timed out after {:?}",
            config.url, config.connect_timeout
        ))),
    }
}

/// 装配核心端点：通道 → `params: null` 保形 → 关闭响应侧便利层（规范 RE-10、§4 C）。
fn build_rpc<T: Transport>(transport: T, call_timeout: Option<Duration>) -> RpcEndpoint {
    let wrapped = Arc::new(NullParamsTransport::new(transport));
    RpcEndpoint::new(
        wrapped,
        RpcConfig::default()
            .with_default_call_timeout(call_timeout)
            .with_responder_convenience(false),
    )
}

/// 入站分诊：先交共享核心（Mode 先于 body，关闭响应侧便利层，规范 M-1 / RE-10），
/// 未被调用侧消费的原帧由适配层按 `raw_frame_mode` 决定交付或丢弃。
async fn dispatch_inbound_frame(
    rpc: &RpcEndpoint,
    frame: Frame,
    raw_frame_mode: bool,
) -> Option<Event> {
    match rpc.on_frame(frame).await {
        Inbound::Consumed => None,
        Inbound::Unmatched(frame) => classify_unmatched(frame, raw_frame_mode),
        // 响应侧便利层已关闭，以下分支不可达；保守兜底不产生事件
        Inbound::Request(_) | Inbound::Notification(_) | Inbound::CancelRequested(_) => None,
    }
}

/// 未命中调用侧的帧交付规则：
/// - 非 raw 模式：`Progress` / `Heartbeat`（修复 G3）与显式 `Final`（规范 M-5 / C19）
///   按 Mode 丢弃，不漏入 `Event::Incoming`；其余（无 Mode / `Notify` / `Cancel`）解析 body，
///   `Request` / `Notification` 交付 `Event::Incoming`，未命中 `Response` 丢弃。
/// - raw 模式（隧道透传）：全部未命中帧（含 `Progress`、`Cancel`、`Final`、`Response` 等）
///   经 `Message::from_bytes` 解析后以 `Event::Incoming { frame, message }` 原帧交付，
///   保留全部帧头、扩展头与 binary，绝不回协议错误。
fn classify_unmatched(frame: Frame, raw_frame_mode: bool) -> Option<Event> {
    if !raw_frame_mode {
        match frame.header.mode {
            Some(FrameMode::Progress) | Some(FrameMode::Heartbeat) => return None,
            Some(FrameMode::Final) => {
                if let Some(rid) = frame.header.route_id.as_deref() {
                    tracing::warn!(
                        route_id = %rid,
                        "[melon-client] terminal frame with an unrecognized Route-Id, dropped"
                    );
                }
                return None;
            }
            _ => {}
        }
    }

    let message = match Message::from_bytes(&frame.body) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!("[melon-client] invalid JSON body: {}", e);
            return None;
        }
    };

    match &message {
        Message::Response(_) => {
            if raw_frame_mode {
                Some(Event::Incoming { frame, message })
            } else {
                if let Some(rid) = frame.header.route_id.as_deref() {
                    tracing::warn!(
                        route_id = %rid,
                        "[melon-client] terminal frame with an unrecognized Route-Id, dropped"
                    );
                }
                None
            }
        }
        Message::Request(_) | Message::Notification(_) => {
            Some(Event::Incoming { frame, message })
        }
    }
}

/// 核心 `melon_rpc::CallError` → `melon-client` 既有 `ClientError`（规范 §5：适配层负责映射）。
///
/// 前四行逐字保持迁移前语义（`Closed` 映射到 `Rpc(RpcError::connection_closed())`，
/// 保证 `authorize` 失败路径发出相同的 `Event::AuthFailed { code: -32000, message: "Connection closed" }`）；
/// 后四项为迁移后才可达的核心情形，映射到既有变体、不新增公开变体。
fn map_call_error(error: melon_rpc::CallError) -> ClientError {
    use melon_rpc::CallError as Core;
    match error {
        Core::Rpc(e) => ClientError::Rpc(RpcError {
            code: e.code,
            message: e.message,
            data: e.data,
        }),
        Core::Timeout => ClientError::CallTimeout,
        Core::Closed => ClientError::Rpc(RpcError::connection_closed()),
        Core::NotReady => ClientError::NotReady,
        Core::Decode(detail) => ClientError::Protocol(detail),
        Core::Cancelled => ClientError::Rpc(RpcError {
            code: -32800,
            message: "cancelled".into(),
            data: None,
        }),
        Core::InvalidInput(detail) => ClientError::Protocol(detail),
        Core::RawConflict => ClientError::Protocol(error.to_string()),
    }
}

/// 指数退避一步（返回的 Future 由调用方 select）
async fn sleep_step(delay: &mut Duration, config: &ClientConfig) {
    tokio::time::sleep(*delay).await;
    *delay = (*delay * 2).min(config.max_reconnect_delay);
}

// ── 单测（golden vector 与发帧形态；WS 往返测试见 tests/integration.rs）──
#[cfg(test)]
mod tests {
    use super::*;

    /// authorize 无应答兜底（2026-11-09 弱点修复）：假服务端接受 WS 建连但
    /// 对 client/authorize 一概不应答——客户端须在 authorize_timeout 内 kick
    /// 断开（Disconnected）并退避重连，而不是永久停在 Connected 后的等待。
    // 注：multi_thread —— current_thread 单线程 runtime 下 tungstenite 握手与
    // 服务端任务互相等待，事件流零事件（实测 5s 无 Connected）
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn authorize_timeout_kicks_silent_connection() {
        use futures::{SinkExt, StreamExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    let (mut write, mut read) = ws.split();
                    // 读一切、应答一概不发（Ping 的 Pong 由 tungstenite 读路径自动回）
                    while read.next().await.is_some() {}
                    let _ = write.close().await;
                });
            }
        });

        let mut cfg = ClientConfig::new(format!("ws://{addr}"))
            .with_credentials(AuthorizeCredentials::user("u", "s"));
        cfg.authorize_timeout = Duration::from_millis(200);
        cfg.initial_reconnect_delay = Duration::from_millis(50);
        let (client, mut events) = MelonClient::connect(cfg);

        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            let mut seen_connected = false;
            while let Some(ev) = events.recv().await {
                match ev {
                    Event::Connected => seen_connected = true,
                    // authorize 超时 kick → 断连清理发 Disconnected：修复生效的判据
                    Event::Disconnected if seen_connected => return true,
                    Event::Authorized { .. } => panic!("不应答服务端上不应出现 Authorized"),
                    _ => {}
                }
            }
            false
        })
        .await;
        assert!(
            observed.unwrap_or(false),
            "5s 内未观察到 authorize 超时 kick 引发的 Disconnected"
        );
        client.close().await;
        srv.abort();
    }

    use super::*;

    /// golden vector 文件结构（test-tools/kdf-vector.json，四端共读的
    /// 唯一拷贝：TS vitest / plugin-user / 本测试 / Python test-tools 各自断言）
    #[derive(serde::Deserialize)]
    struct KdfVectorFile {
        algorithm: String,
        iterations: u32,
        #[serde(rename = "dkLen")]
        dk_len: usize,
        vectors: Vec<KdfVector>,
    }

    #[derive(serde::Deserialize)]
    struct KdfVector {
        password: String,
        salt: String,
        derived: String,
    }

    /// golden vector 锁定：derive_secret 与向量文件逐条一致，且常量同源——
    /// 任何一端改常量必有一端红灯（防"全员登不上"的静默事故）
    #[test]
    fn kdf_golden_vector() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-tools/kdf-vector.json");
        let content = std::fs::read_to_string(&path)
            .expect("golden vector 文件必须存在（test-tools/kdf-vector.json）");
        let file: KdfVectorFile = serde_json::from_str(&content).unwrap();
        assert_eq!(file.algorithm, "PBKDF2-HMAC-SHA256");
        assert_eq!(file.iterations, KDF_ITERATIONS);
        assert_eq!(file.dk_len, KDF_DKLEN);
        assert!(!file.vectors.is_empty());
        for v in &file.vectors {
            assert_eq!(
                derive_secret(&v.password, &v.salt),
                v.derived,
                "golden vector 不一致: password={}",
                v.password
            );
        }
    }

    #[test]
    fn derive_secret_deterministic_and_hex_shaped() {
        let salt = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let a = derive_secret("password", salt);
        let b = derive_secret("password", salt);
        assert_eq!(a, b); // 确定性
        assert_eq!(a.len(), 64); // 32B → 64 hex
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        // 不同 password → 不同派生值
        assert_ne!(a, derive_secret("password2", salt));
    }

    /// 阶段 13 协议：authorize 发帧键为 secret（旧 password 键已被服务端拒绝）
    #[test]
    fn authorize_params_use_secret_key() {
        let cred = AuthorizeCredentials::user("alice", "derived-hex-64");
        let params = cred.to_params();
        assert_eq!(params["username"], json!("alice"));
        assert_eq!(params["secret"], json!("derived-hex-64"));
        assert!(params.get("password").is_none());
        // name 缺省回退 username（服务端 decl 语义）
        assert_eq!(params["name"], json!("alice"));
    }

    /// 统一版本模型 §7.1：authorize 的实体版本是可选字段，缺省不带
    #[test]
    fn authorize_params_omit_version_by_default() {
        let params = AuthorizeCredentials::user("alice", "derived-hex-64").to_params();
        assert!(params.get("version").is_none(), "{params}");
        let params = AuthorizeCredentials::device("device-x", "derived", "测试设备", "/tmp").to_params();
        assert!(params.get("version").is_none(), "{params}");
        // 其余字段照旧
        assert_eq!(params["category"], json!(["device"]));
        assert_eq!(params["protocolVersion"], json!(melon_protocol::PROTOCOL_VERSION));
    }

    /// 统一版本模型 §7.1：调用方经 with_version 传入自己的版本后，请求带上 version
    #[test]
    fn authorize_params_carry_version_when_set() {
        let params = AuthorizeCredentials::user("alice", "derived-hex-64")
            .with_version("0.1.0")
            .to_params();
        assert_eq!(params["version"], json!("0.1.0"));
        assert_eq!(params["username"], json!("alice"));
        let params = AuthorizeCredentials::device("device-x", "derived", "测试设备", "/tmp")
            .with_version("0.4.0")
            .to_params();
        assert_eq!(params["version"], json!("0.4.0"));
    }

    /// 锁定核心 `CallError` 全部 8 个变体到 `ClientError` 的映射（规范 §5）。
    #[test]
    fn map_call_error_covers_all_core_variants() {
        use melon_rpc::{CallError as Core, RpcError as CoreRpc};

        match map_call_error(Core::Rpc(CoreRpc {
            code: -32001,
            message: "Target not found".into(),
            data: Some(json!({ "k": 1 })),
        })) {
            ClientError::Rpc(r) => {
                assert_eq!(r.code, -32001);
                assert_eq!(r.message, "Target not found");
                assert_eq!(r.data, Some(json!({ "k": 1 })));
            }
            other => panic!("expected Rpc, got {other:?}"),
        }

        assert!(matches!(map_call_error(Core::Timeout), ClientError::CallTimeout));

        // 断连收敛文案与错误码逐字保留（authorize 失败路径依赖）
        match map_call_error(Core::Closed) {
            ClientError::Rpc(r) => {
                assert_eq!(r.code, -32000);
                assert_eq!(r.message, "Connection closed");
                assert_eq!(r.data, None);
            }
            other => panic!("expected Rpc(connection_closed), got {other:?}"),
        }

        assert!(matches!(map_call_error(Core::NotReady), ClientError::NotReady));

        // 迁移后才可达的四类核心错误，映射到既有变体
        assert!(matches!(
            map_call_error(Core::Decode("bad".into())),
            ClientError::Protocol(ref s) if s == "bad"
        ));
        match map_call_error(Core::Cancelled) {
            ClientError::Rpc(r) => {
                assert_eq!(r.code, -32800);
                assert_eq!(r.message, "cancelled");
                assert_eq!(r.data, None);
            }
            other => panic!("expected Rpc(-32800), got {other:?}"),
        }
        assert!(matches!(
            map_call_error(Core::InvalidInput("bad id".into())),
            ClientError::Protocol(ref s) if s == "bad id"
        ));
        assert!(matches!(
            map_call_error(Core::RawConflict),
            ClientError::Protocol(ref s) if s == "raw or id already in flight"
        ));
    }
}

/// 规范 A11：共享测试向量经 `melon-client` 适配器（`build_rpc` + `NullParamsTransport` +
/// `map_call_error` + `dispatch_inbound_frame`）跑一遍。
///
/// 向量文件的 `access` 只有 `plugin` / `host`；`melon-client` 不设 Source，等同 `plugin`，
/// 且只需达到 L1（规范 §6.7）。`access == "host"`（`C20`）与 L2（`stream: true` 或显式 `cancel`）
/// 向量显式列入 [`EXPECTED_SKIPPED`] 并记录原因；向量集若有增减，清单不匹配即失败。
#[cfg(test)]
mod rpc_vector_tests {
    use super::*;
    use melon_rpc::{BoxSendFuture, SendError};
    use std::collections::HashMap;
    use std::path::PathBuf;
    use tokio::task::JoinHandle;

    const ANY: &str = "*";

    /// 预期跳过的向量（按 `caller.json` 顺序）：1 条 `access == "host"` + 7 条 L2 流式 / 显式 cancel。
    const EXPECTED_SKIPPED: &[(&str, &str)] = &[
        ("C05", "L2 流式调用（stream: true），melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C06", "L2 流式调用（stream: true），melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C08", "L2 流式调用（stream: true），melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C14", "L2 流式调用（stream: true），melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C20", "access == \"host\"，属 Host 适配器（melon-client 不设 Source，等同 plugin）"),
        ("C21", "L2 显式 cancel 动作，melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C29", "L2 显式 cancel 动作，melon-client 迁移仅需 L1（规范 §6.7）"),
        ("C31", "L2 流式调用（stream: true），melon-client 迁移仅需 L1（规范 §6.7）"),
    ];

    fn load_caller_vectors() -> Vec<Value> {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-tools/rpc-vectors/caller.json");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("vector file {} must exist: {e}", path.display()));
        let doc: Value = serde_json::from_str(&text)
            .unwrap_or_else(|e| panic!("{} must be valid JSON: {e}", path.display()));
        assert_eq!(doc["schema"], "melon-rpc-vectors/1");
        doc["vectors"].as_array().cloned().unwrap_or_default()
    }

    fn base64_decode(text: &str) -> Vec<u8> {
        fn val(c: u8) -> u32 {
            match c {
                b'A'..=b'Z' => u32::from(c - b'A'),
                b'a'..=b'z' => u32::from(c - b'a') + 26,
                b'0'..=b'9' => u32::from(c - b'0') + 52,
                b'+' => 62,
                b'/' => 63,
                _ => panic!("invalid base64 char: {:?}", c as char),
            }
        }
        let mut out = Vec::with_capacity(text.len() / 4 * 3);
        let (mut acc, mut bits) = (0u32, 0u32);
        for &c in text.as_bytes() {
            if c == b'=' {
                break;
            }
            acc = (acc << 6) | val(c);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((acc >> bits) as u8);
            }
        }
        out
    }

    fn opt_str(spec: &Value, key: &str, allow_any: bool) -> Result<Option<String>, String> {
        match spec.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => {
                if s == ANY && !allow_any {
                    return Err(format!("wildcard '*' not allowed in {key}"));
                }
                Ok(Some(s.clone()))
            }
            Some(other) => Err(format!("field {key} must be string, got {other}")),
        }
    }

    fn body_bytes(spec: &Value) -> Vec<u8> {
        match (spec.get("body"), spec.get("bodyJson")) {
            (Some(Value::String(s)), _) => s.as_bytes().to_vec(),
            (_, Some(v)) => serde_json::to_vec(v).unwrap(),
            _ => Vec::new(),
        }
    }

    fn binary_of(spec: &Value) -> Result<Option<bytes::Bytes>, String> {
        match spec.get("binaryB64") {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(bytes::Bytes::from(base64_decode(s)))),
            Some(other) => Err(format!("binaryB64 must be string, got {other}")),
        }
    }

    fn ext_of(spec: &Value) -> Result<Vec<(String, String)>, String> {
        let Some(pairs) = spec.get("ext") else {
            return Ok(Vec::new());
        };
        let arr = pairs
            .as_array()
            .ok_or_else(|| format!("ext must be array, got {pairs}"))?;
        arr.iter()
            .map(|p| {
                let p = p
                    .as_array()
                    .filter(|a| a.len() == 2)
                    .ok_or("ext entry must be [name, value]")?;
                Ok((
                    p[0].as_str().ok_or("ext name must be string")?.to_string(),
                    p[1].as_str().ok_or("ext value must be string")?.to_string(),
                ))
            })
            .collect()
    }

    fn frame_from(spec: &Value) -> Result<Frame, String> {
        let mode = match opt_str(spec, "mode", false)? {
            None => None,
            Some(s) => Some(
                FrameMode::parse(&s).ok_or_else(|| format!("unknown Mode in vector: {s}"))?,
            ),
        };
        let body = body_bytes(spec);
        Ok(Frame {
            header: FrameHeader {
                content_length: body.len() as u64,
                target: opt_str(spec, "target", false)?,
                source: opt_str(spec, "source", false)?,
                route_id: opt_str(spec, "routeId", false)?,
                mode,
                extensions: ext_of(spec)?,
            },
            body,
            binary: binary_of(spec)?,
        })
    }

    fn expect_header(actual: Option<&str>, expected: Option<&Value>, name: &str) -> Result<(), String> {
        match expected {
            None | Some(Value::Null) => {
                if let Some(a) = actual {
                    return Err(format!("{name} must be absent, got {a:?}"));
                }
            }
            Some(Value::String(s)) if s == ANY => {}
            Some(Value::String(s)) => {
                if actual != Some(s.as_str()) {
                    return Err(format!("{name}: expected {s:?}, got {actual:?}"));
                }
            }
            Some(other) => return Err(format!("{name} expectation must be string, got {other}")),
        }
        Ok(())
    }

    fn binary_matches(expected: &Value, actual: Option<&bytes::Bytes>) -> Result<bool, String> {
        let want = binary_of(expected)?;
        Ok(match (actual, want) {
            (None, None) => true,
            (Some(a), Some(w)) => a.as_ref() == w.as_ref(),
            _ => false,
        })
    }

    fn expect_frame(actual: &Frame, expected: &Value) -> Result<(), String> {
        expect_header(actual.header.target.as_deref(), expected.get("target"), "target")?;
        expect_header(actual.header.source.as_deref(), expected.get("source"), "source")?;
        expect_header(
            actual.header.route_id.as_deref(),
            expected.get("routeId"),
            "routeId",
        )?;
        expect_header(
            actual.header.mode.as_ref().map(FrameMode::as_str),
            expected.get("mode"),
            "mode",
        )?;
        let text = String::from_utf8_lossy(&actual.body).into_owned();
        match (expected.get("body"), expected.get("bodyJson")) {
            (Some(Value::String(s)), _) if s == ANY => {}
            (Some(Value::String(s)), _) => {
                if actual.body != s.as_bytes() {
                    return Err(format!("body: expected {s:?}, got {text:?}"));
                }
            }
            (_, Some(want)) => {
                let got: Value = serde_json::from_slice(&actual.body)
                    .map_err(|_| format!("body is not JSON: {text:?}"))?;
                if got != *want {
                    return Err(format!("bodyJson: expected {want}, got {got}"));
                }
            }
            _ => {
                if !actual.body.is_empty() {
                    return Err(format!("body must be empty, got {text:?}"));
                }
            }
        }
        if !binary_matches(expected, actual.binary.as_ref())? {
            return Err("binary mismatch".into());
        }
        let want_ext = ext_of(expected)?;
        if actual.header.extensions != want_ext {
            return Err(format!(
                "ext: expected {want_ext:?}, got {:?}",
                actual.header.extensions
            ));
        }
        Ok(())
    }

    struct VectorTransport {
        tx: mpsc::UnboundedSender<Frame>,
        down: Arc<AtomicBool>,
    }

    impl Transport for VectorTransport {
        fn send(&self, frame: Frame) -> BoxSendFuture {
            let tx = self.tx.clone();
            let down = self.down.clone();
            Box::pin(async move {
                if down.load(Ordering::SeqCst) {
                    return Err(SendError::Closed);
                }
                tx.send(frame).map_err(|_| SendError::Closed)
            })
        }

        fn try_send(&self, frame: Frame) -> Result<(), SendError> {
            if self.down.load(Ordering::SeqCst) {
                return Err(SendError::Closed);
            }
            self.tx.send(frame).map_err(|_| SendError::Closed)
        }
    }

    enum HarnessEvent {
        Settled {
            raw: Option<String>,
            id: String,
            result: Result<(Value, Option<bytes::Bytes>), ClientError>,
        },
        Incoming(Event),
    }

    struct ClientVectorHarness {
        rpc: RpcEndpoint,
        down: Arc<AtomicBool>,
        tx_rx: mpsc::UnboundedReceiver<Frame>,
        event_tx: mpsc::UnboundedSender<HarnessEvent>,
        event_rx: mpsc::UnboundedReceiver<HarnessEvent>,
        tasks: HashMap<String, JoinHandle<()>>,
    }

    impl ClientVectorHarness {
        fn new() -> Self {
            let (tx, tx_rx) = mpsc::unbounded_channel();
            let (event_tx, event_rx) = mpsc::unbounded_channel();
            let down = Arc::new(AtomicBool::new(false));
            let transport = VectorTransport {
                tx,
                down: down.clone(),
            };
            // 经 melon-client 真实的私有端点装配（含 NullParamsTransport 与 responder_convenience=false）
            let rpc = build_rpc(transport, None);
            Self {
                rpc,
                down,
                tx_rx,
                event_tx,
                event_rx,
                tasks: HashMap::new(),
            }
        }

        async fn step(&mut self, when: &Value) -> Result<(), String> {
            if let Some(call) = when.get("call") {
                let target = call["target"].as_str().ok_or("call.target must be string")?.to_string();
                let method = call["method"].as_str().ok_or("call.method must be string")?.to_string();
                let params = call.get("params").cloned().unwrap_or(Value::Null);
                let raw = opt_str(call, "raw", false)?;
                let timeout = call
                    .get("timeoutMs")
                    .and_then(Value::as_u64)
                    .map(Duration::from_millis);
                let binary = binary_of(call)?;
                let Some(id) = call.get("id").and_then(Value::as_str).map(str::to_string) else {
                    // 非字符串 id（如 C30 Step 1）：新核心只接受字符串 id，映射到 ClientError::Protocol
                    let id_repr = call.get("id").map(Value::to_string).unwrap_or_default();
                    let _ = self.event_tx.send(HarnessEvent::Settled {
                        raw,
                        id: id_repr,
                        result: Err(map_call_error(melon_rpc::CallError::InvalidInput(
                            "id must be a string".into(),
                        ))),
                    });
                    return Ok(());
                };
                let key = raw.clone().unwrap_or_else(|| id.clone());
                let req = CallRequest {
                    target,
                    method,
                    params,
                    id: id.clone(),
                    raw: raw.clone(),
                    timeout,
                    binary,
                };
                match self.rpc.call_with(req) {
                    Ok(future) => {
                        let event_tx = self.event_tx.clone();
                        let handle = tokio::spawn(async move {
                            let res = match future.await {
                                Ok(out) => Ok((out.result, out.binary)),
                                Err(err) => Err(map_call_error(err)),
                            };
                            let _ = event_tx.send(HarnessEvent::Settled { raw, id, result: res });
                        });
                        self.tasks.insert(key, handle);
                    }
                    Err(err) => {
                        let _ = self.event_tx.send(HarnessEvent::Settled {
                            raw,
                            id,
                            result: Err(map_call_error(err)),
                        });
                    }
                }
                return Ok(());
            }
            if let Some(notify) = when.get("notify") {
                let target = notify["target"].as_str().ok_or("notify.target must be string")?;
                let method = notify["method"].as_str().ok_or("notify.method must be string")?;
                let params = notify.get("params").cloned().unwrap_or(Value::Null);
                let binary = binary_of(notify)?;
                let res = if binary.is_some() {
                    self.rpc.notify_binary(target, method, params, binary).await
                } else {
                    self.rpc.notify(target, method, params).await
                };
                let _ = res;
                return Ok(());
            }
            if let Some(abandon) = when.get("abandon") {
                let key = abandon["raw"]
                    .as_str()
                    .or_else(|| abandon["id"].as_str())
                    .ok_or("abandon needs raw or id")?;
                if let Some(handle) = self.tasks.remove(key) {
                    handle.abort();
                    let _ = handle.await;
                }
                return Ok(());
            }
            if let Some(recv) = when.get("recv") {
                let frame = frame_from(recv)?;
                // 经 melon-client 真实的非 raw 入站分诊（Mode 先于 body）
                if let Some(ev) = dispatch_inbound_frame(&self.rpc, frame, false).await {
                    let _ = self.event_tx.send(HarnessEvent::Incoming(ev));
                }
                return Ok(());
            }
            if let Some(ms) = when.get("waitMs").and_then(Value::as_u64) {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                return Ok(());
            }
            if when.get("disconnect").is_some() {
                self.rpc.on_disconnected();
                return Ok(());
            }
            if when.get("transportDown").is_some() {
                self.down.store(true, Ordering::SeqCst);
                return Ok(());
            }
            if when.get("transportUp").is_some() {
                self.down.store(false, Ordering::SeqCst);
                return Ok(());
            }
            Err(format!("unsupported action: {when}"))
        }

        async fn quiesce(&self) {
            for _ in 0..32 {
                tokio::task::yield_now().await;
            }
        }

        fn drain_frames(&mut self) -> Vec<Frame> {
            let mut out = Vec::new();
            while let Ok(f) = self.tx_rx.try_recv() {
                out.push(f);
            }
            out
        }

        fn drain_events(&mut self) -> Vec<HarnessEvent> {
            let mut out = Vec::new();
            while let Ok(e) = self.event_rx.try_recv() {
                out.push(e);
            }
            out
        }
    }

    fn event_matches(event: &HarnessEvent, expected: &Value) -> Result<bool, String> {
        let Some(want) = expected.get("settled") else {
            return Err(format!("unsupported expectation: {expected}"));
        };
        let HarnessEvent::Settled { raw, id, result } = event else {
            return Ok(false);
        };
        if let Some(want_raw) = opt_str(want, "raw", false)? {
            if raw.as_deref() != Some(want_raw.as_str()) {
                return Ok(false);
            }
        }
        if let Some(want_id) = opt_str(want, "id", false)? {
            if id != &want_id {
                return Ok(false);
            }
        }
        let outcome = want["outcome"].as_str().ok_or("settled needs outcome")?;
        match (result, outcome) {
            (Ok((val, bin)), "ok") => {
                if let Some(want_res) = want.get("result") {
                    if val != want_res {
                        return Err(format!("result: expected {want_res}, got {val}"));
                    }
                }
                binary_matches(want, bin.as_ref())
            }
            (Err(ClientError::CallTimeout), "timeout") => Ok(true),
            (Err(ClientError::NotReady), "notReady") => Ok(true),
            (Err(ClientError::Rpc(r)), "closed") => {
                Ok(r.code == -32000 && r.message == "Connection closed" && r.data.is_none())
            }
            (Err(ClientError::Rpc(r)), "cancelled") => {
                Ok(r.code == -32800 && r.message == "cancelled" && r.data.is_none())
            }
            (Err(ClientError::Rpc(r)), "rpcError") => {
                let code_ok = want.get("code").and_then(Value::as_i64) == Some(r.code);
                let msg_ok = want
                    .get("message")
                    .and_then(Value::as_str)
                    .is_none_or(|m| m == r.message);
                let data_ok = want
                    .get("data")
                    .is_none_or(|d| Some(d) == r.data.as_ref());
                Ok(code_ok && msg_ok && data_ok)
            }
            (Err(ClientError::Protocol(msg)), "rawConflict") => {
                Ok(msg == "raw or id already in flight")
            }
            (Err(ClientError::Protocol(msg)), "invalidInput") => Ok(
                msg.contains("must be non-empty")
                    || msg.contains("must not contain")
                    || msg == "id must be a string",
            ),
            (Err(ClientError::Protocol(msg)), "decode") => Ok(
                msg != "raw or id already in flight"
                    && !msg.contains("must be non-empty")
                    && !msg.contains("must not contain")
                    && msg != "id must be a string",
            ),
            _ => Ok(false),
        }
    }

    fn check_step(frames: &[Frame], events: &[HarnessEvent], then: &[Value]) -> Result<(), String> {
        let mut frame_index = 0;
        let mut used = vec![false; events.len()];
        for expected in then {
            if let Some(want) = expected.get("tx") {
                let actual = frames
                    .get(frame_index)
                    .ok_or_else(|| format!("missing tx frame {want:?}"))?;
                expect_frame(actual, want)?;
                frame_index += 1;
            } else {
                let mut hit = false;
                for (idx, ev) in events.iter().enumerate() {
                    if used[idx] {
                        continue;
                    }
                    if event_matches(ev, expected)? {
                        used[idx] = true;
                        hit = true;
                        break;
                    }
                }
                if !hit {
                    return Err(format!("no event satisfies {expected:?}"));
                }
            }
        }
        if frame_index != frames.len() {
            return Err(format!("unexpected extra tx frames: {}", frames.len() - frame_index));
        }
        for (idx, ev) in events.iter().enumerate() {
            if !used[idx] {
                match ev {
                    HarnessEvent::Incoming(e) => {
                        return Err(format!("unexpected Event::Incoming leaked: {e:?}"));
                    }
                    HarnessEvent::Settled { raw, id, result } => {
                        return Err(format!(
                            "unexpected settled event raw={raw:?} id={id:?} result={result:?}"
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn skip_reason(vector: &Value) -> Option<&'static str> {
        let id = vector["id"].as_str().unwrap_or("");
        if vector["access"].as_str().unwrap_or("plugin") != "plugin" {
            return Some("access != plugin");
        }
        let steps = vector["steps"].as_array()?;
        for step in steps {
            let when = &step["when"];
            if when
                .get("call")
                .and_then(|c| c.get("stream"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Some("L2 stream");
            }
            if when.get("cancel").is_some() {
                return Some("L2 cancel");
            }
        }
        let _ = id;
        None
    }

    async fn run_vector(vector: &Value) -> Result<(), String> {
        let mut harness = ClientVectorHarness::new();
        for (idx, step) in vector["steps"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            harness
                .step(&step["when"])
                .await
                .map_err(|e| format!("step {}: {e}", idx + 1))?;
            harness.quiesce().await;
            let frames = harness.drain_frames();
            let events = harness.drain_events();
            let then = step["then"].as_array().cloned().unwrap_or_default();
            check_step(&frames, &events, &then).map_err(|e| format!("step {}: {e}", idx + 1))?;
        }
        Ok(())
    }

    #[test]
    fn caller_l1_plugin_vectors_through_melon_client_adapter() {
        let vectors = load_caller_vectors();
        let mut skipped = Vec::new();
        let mut ran = Vec::new();
        let mut failures = Vec::new();

        for vector in &vectors {
            let id = vector["id"].as_str().unwrap_or("?");
            if skip_reason(vector).is_some() {
                skipped.push(id.to_string());
                continue;
            }
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("runtime")
                .block_on(run_vector(vector));
            match result {
                Ok(()) => ran.push(id.to_string()),
                Err(e) => failures.push(format!("{id}: {e}")),
            }
        }

        let expected_skipped: Vec<&str> = EXPECTED_SKIPPED.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            skipped, expected_skipped,
            "跳过清单与预期不一致：向量集合有增减，或某条向量可映射状态发生变化"
        );
        assert!(
            failures.is_empty(),
            "melon-client L1 向量失败:\n{}",
            failures.join("\n")
        );
        assert_eq!(ran.len(), 23, "expected 23 L1 plugin vectors to run, ran: {ran:?}");
    }
}
