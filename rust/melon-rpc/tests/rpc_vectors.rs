//! 共享测试向量的 runner：三组向量全量跑在本 crate 上。
//!
//! K 组经 melon-protocol 的 `Codec`；C / S 组经 [`RpcEndpoint`]——每条向量一个全新的端点、
//! 一个暂停的虚拟时钟和一个假传输。向量格式见 `test-tools/rpc-vectors/README.md`。
//!
//! `access: "plugin"` 的 C / S 向量再经 stdio 插件适配器（[`PluginRpc`]）跑一遍（规范 A11：
//! 每个接入以同一组向量经其适配器跑通为验收）。`access: "host"` 的向量只属于 Host 适配器。
//!
//! 不引入新的测试依赖：base64 是文件内的最小实现。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use melon_protocol::{Codec, Frame, FrameHeader, FrameMode};
use melon_rpc::plugin::PluginRpc;
use melon_rpc::{
    BoxSendFuture, CallError, CallOutput, CallRequest, HeartbeatHandle, HostTransport, Inbound,
    IncomingRequest, Payload, ProgressEvent, RpcConfig, RpcEndpoint, SendError, StreamEvent,
    Transport,
};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::codec::{Decoder, Encoder};

/// 期望值里的通配符：该字段取任意值（含不存在）
const ANY: &str = "*";

// ── 加载 ──

fn load_vectors() -> Vec<(&'static str, Value)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-tools/rpc-vectors");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("vector dir {} must exist: {e}", dir.display()))
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for file in files {
        let group: &'static str = match file.file_name().and_then(|n| n.to_str()) {
            Some("codec.json") => "codec",
            Some("caller.json") => "caller",
            Some("responder.json") => "responder",
            Some(other) => panic!("unknown vector file {other}"),
            None => panic!("vector file name is not UTF-8: {}", file.display()),
        };
        let doc: Value =
            serde_json::from_str(&std::fs::read_to_string(&file).expect("vector file readable"))
                .unwrap_or_else(|e| panic!("{} must be valid JSON: {e}", file.display()));
        assert_eq!(
            doc["schema"], "melon-rpc-vectors/1",
            "unexpected vector schema"
        );
        for vector in doc["vectors"].as_array().cloned().unwrap_or_default() {
            assert_eq!(
                vector["role"].as_str(),
                Some(group),
                "vector file and role must agree"
            );
            out.push((group, vector));
        }
    }
    out
}

// ── base64（标准字母表，带填充）──

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(B64_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(B64_ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn base64_decode(text: &str) -> Vec<u8> {
    fn value_of(c: u8) -> u32 {
        match c {
            b'A'..=b'Z' => u32::from(c - b'A'),
            b'a'..=b'z' => u32::from(c - b'a') + 26,
            b'0'..=b'9' => u32::from(c - b'0') + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("invalid base64 character in vector: {:?}", c as char),
        }
    }
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &c in text.as_bytes() {
        if c == b'=' {
            break;
        }
        acc = (acc << 6) | value_of(c);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

// ── 向量的帧与载荷表示 ──

fn opt_str(spec: &Value, key: &str, allow_any: bool) -> Result<Option<String>, String> {
    match spec.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            if s == ANY && !allow_any {
                return Err(format!(
                    "wildcard \"*\" is only allowed in expectations, found in {key}"
                ));
            }
            Ok(Some(s.clone()))
        }
        Some(other) => Err(format!("field {key} must be a string, got {other}")),
    }
}

fn body_bytes(spec: &Value) -> Vec<u8> {
    match (spec.get("body"), spec.get("bodyJson")) {
        (Some(Value::String(s)), _) => s.as_bytes().to_vec(),
        (_, Some(v)) => serde_json::to_vec(v).unwrap(),
        _ => Vec::new(),
    }
}

fn binary_of(spec: &Value) -> Result<Option<Bytes>, String> {
    match spec.get("binaryB64") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(Bytes::from(base64_decode(s)))),
        Some(other) => Err(format!("binaryB64 must be a string, got {other}")),
    }
}

fn ext_of(spec: &Value) -> Result<Vec<(String, String)>, String> {
    let Some(pairs) = spec.get("ext") else {
        return Ok(Vec::new());
    };
    let pairs = pairs
        .as_array()
        .ok_or_else(|| format!("ext must be an array of [name, value], got {pairs}"))?;
    pairs
        .iter()
        .map(|pair| {
            let pair = pair
                .as_array()
                .filter(|p| p.len() == 2)
                .ok_or("ext entries must be [name, value]")?;
            Ok((
                pair[0]
                    .as_str()
                    .ok_or("ext name must be a string")?
                    .to_string(),
                pair[1]
                    .as_str()
                    .ok_or("ext value must be a string")?
                    .to_string(),
            ))
        })
        .collect()
}

fn payload_from(spec: &Value) -> Result<Payload, String> {
    Ok(Payload::new(body_bytes(spec), binary_of(spec)?))
}

/// 入站帧：字段均为确定值
fn frame_from(spec: &Value) -> Result<Frame, String> {
    let mode = match opt_str(spec, "mode", false)? {
        None => None,
        Some(s) => {
            Some(FrameMode::parse(&s).ok_or_else(|| format!("unknown Mode in vector: {s}"))?)
        }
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

// ── 期望的比较：未写的头必须不存在，"*" 表示任意 ──

fn expect_header(actual: Option<&str>, expected: Option<&Value>, name: &str) -> Result<(), String> {
    match expected {
        None | Some(Value::Null) => {
            if let Some(actual) = actual {
                return Err(format!("{name} must be absent, got {actual:?}"));
            }
        }
        Some(Value::String(s)) if s == ANY => {}
        Some(Value::String(s)) => {
            if actual != Some(s.as_str()) {
                return Err(format!("{name}: expected {s:?}, got {actual:?}"));
            }
        }
        Some(other) => return Err(format!("{name} expectation must be a string, got {other}")),
    }
    Ok(())
}

/// 比较 body / binary / ext。既没写 body 也没写 bodyJson 表示 body 必须为空。
fn expect_payload(
    body: &[u8],
    binary: Option<&Bytes>,
    ext: &[(String, String)],
    expected: &Value,
) -> Result<(), String> {
    let text = String::from_utf8_lossy(body).into_owned();
    match (expected.get("body"), expected.get("bodyJson")) {
        (Some(Value::String(s)), _) if s == ANY => {}
        (Some(Value::String(s)), _) => {
            if body != s.as_bytes() {
                return Err(format!("body: expected {s:?}, got {text:?}"));
            }
        }
        (_, Some(want)) => {
            let got: Value =
                serde_json::from_slice(body).map_err(|_| format!("body is not JSON: {text:?}"))?;
            if got != *want {
                return Err(format!("bodyJson: expected {want}, got {got}"));
            }
        }
        _ => {
            if !body.is_empty() {
                return Err(format!(
                    "body must be empty, got {} bytes: {text:?}",
                    body.len()
                ));
            }
        }
    }

    match expected.get("binaryB64") {
        None | Some(Value::Null) => {
            if binary.is_some() {
                return Err("binary must be absent".to_string());
            }
        }
        Some(Value::String(s)) => {
            let want = base64_decode(s);
            let got = binary.map(|b| b.as_ref()).unwrap_or(&[]);
            if got != want.as_slice() {
                return Err(format!("binary: expected {want:?}, got {got:?}"));
            }
        }
        Some(other) => {
            return Err(format!(
                "binaryB64 expectation must be a string, got {other}"
            ))
        }
    }

    let want_ext = ext_of(expected)?;
    if ext != want_ext.as_slice() {
        return Err(format!("ext: expected {want_ext:?}, got {ext:?}"));
    }
    Ok(())
}

fn expect_frame(actual: &Frame, expected: &Value) -> Result<(), String> {
    expect_header(
        actual.header.target.as_deref(),
        expected.get("target"),
        "Target",
    )?;
    expect_header(
        actual.header.source.as_deref(),
        expected.get("source"),
        "Source",
    )?;
    expect_header(
        actual.header.route_id.as_deref(),
        expected.get("routeId"),
        "Route-Id",
    )?;
    let mode = actual.header.mode.map(|m| m.as_str());
    expect_header(mode, expected.get("mode"), "Mode")?;
    expect_payload(
        &actual.body,
        actual.binary.as_ref(),
        &actual.header.extensions,
        expected,
    )
}

// ── codec 组（K）──

enum CodecOutput {
    Decoded(Frame),
    CodecError(String),
    Encoded(Vec<u8>),
}

fn run_codec_step(when: &Value, buf: &mut BytesMut) -> Result<Vec<CodecOutput>, String> {
    let entries: Vec<(&String, &Value)> = when
        .as_object()
        .map(|m| m.iter().collect())
        .unwrap_or_default();
    let (action, arg) = match entries.as_slice() {
        [(action, arg)] => (*action, *arg),
        _ => {
            return Err(format!(
                "`when` must contain exactly one action, got {when}"
            ))
        }
    };
    match action.as_str() {
        "encode" => {
            let frame = frame_from(arg)?;
            let mut out = BytesMut::new();
            let mut codec = Codec;
            codec
                .encode(frame, &mut out)
                .map_err(|e| format!("encode failed: {e}"))?;
            Ok(vec![CodecOutput::Encoded(out.to_vec())])
        }
        "feed" => {
            let text = arg["bytesB64"]
                .as_str()
                .ok_or("feed needs a bytesB64 string")?;
            buf.extend_from_slice(&base64_decode(text));
            let mut produced = Vec::new();
            loop {
                let mut codec = Codec;
                match codec.decode(buf) {
                    Ok(Some(frame)) => produced.push(CodecOutput::Decoded(frame)),
                    Ok(None) => break,
                    Err(e) => {
                        // 出错后缓冲不再可信：清空；每个 codecError 用例都从空缓冲开始
                        buf.clear();
                        produced.push(CodecOutput::CodecError(e.to_string()));
                        break;
                    }
                }
            }
            Ok(produced)
        }
        other => Err(format!("codec vectors do not support action {other:?}")),
    }
}

fn check_codec_step(got: &[CodecOutput], then: &[Value], label: &str) -> Result<(), String> {
    let describe = |o: &CodecOutput| match o {
        CodecOutput::Decoded(_) => "a decoded frame".to_string(),
        CodecOutput::CodecError(m) => format!("codec error {m:?}"),
        CodecOutput::Encoded(b) => format!("encoded bytes, {} bytes", b.len()),
    };
    if got.len() != then.len() {
        return Err(format!(
            "{label}: expected {} output(s), got {}: expected {then:?}; got {}",
            then.len(),
            got.len(),
            got.iter().map(describe).collect::<Vec<_>>().join(" | ")
        ));
    }
    for (expected, actual) in then.iter().zip(got) {
        if let Some(frame) = expected.get("decoded") {
            match actual {
                CodecOutput::Decoded(decoded) => {
                    expect_frame(decoded, frame).map_err(|e| format!("{label}: {e}"))?
                }
                other => {
                    return Err(format!(
                        "{label}: expected a decoded frame, got {}",
                        describe(other)
                    ))
                }
            }
        } else if let Some(Value::String(needle)) = expected.get("codecError") {
            match actual {
                CodecOutput::CodecError(msg) if msg.contains(needle.as_str()) => {}
                other => {
                    return Err(format!(
                        "{label}: codec error should contain {needle:?}, got {}",
                        describe(other)
                    ))
                }
            }
        } else if let Some(Value::String(want)) = expected.get("bytesB64") {
            match actual {
                CodecOutput::Encoded(bytes) if base64_encode(bytes) == *want => {}
                other => {
                    return Err(format!(
                        "{label}: encoded bytes differ from {want}, got {}",
                        describe(other)
                    ))
                }
            }
        } else {
            return Err(format!("{label}: unsupported expectation {expected}"));
        }
    }
    Ok(())
}

// ── 端点组（C / S）：假传输 ──

struct HarnessTransport {
    tx: mpsc::UnboundedSender<Frame>,
    down: AtomicBool,
}

impl Transport for HarnessTransport {
    fn send(&self, frame: Frame) -> BoxSendFuture {
        if self.down.load(Ordering::SeqCst) {
            return Box::pin(async { Err(SendError::Closed) });
        }
        let tx = self.tx.clone();
        Box::pin(async move { tx.send(frame).map_err(|_| SendError::Closed) })
    }

    fn try_send(&self, frame: Frame) -> Result<(), SendError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(SendError::Closed);
        }
        self.tx.send(frame).map_err(|_| SendError::Closed)
    }
}

/// 实现暴露给 runner 的可观测事件
#[derive(Debug)]
enum Event {
    Settled {
        raw: Option<String>,
        id: String,
        result: Result<CallOutput, CallError>,
    },
    Progress(ProgressEvent),
    Request {
        route_id: String,
        source: Option<String>,
        id: Value,
        method: String,
        params: Value,
        binary: Option<Bytes>,
    },
    Notification {
        method: String,
        params: Value,
        source: Option<String>,
        binary: Option<Bytes>,
    },
    CancelRequested(String),
}

enum Spawn {
    Plain(melon_rpc::CallFuture),
    Stream(melon_rpc::CallStream),
}

struct Harness {
    endpoint: RpcEndpoint,
    transport: Arc<HarnessTransport>,
    frames: mpsc::UnboundedReceiver<Frame>,
    events: mpsc::UnboundedReceiver<Event>,
    events_tx: mpsc::UnboundedSender<Event>,
    /// 在途调用的等待任务，按 raw（无 raw 时按 id）索引
    calls: HashMap<String, JoinHandle<()>>,
    /// 先前交付、仍被持有的入站请求上下文
    requests: HashMap<String, IncomingRequest>,
    heartbeats: HashMap<String, HeartbeatHandle>,
}

impl Harness {
    /// `via_plugin_adapter`：端点由 [`PluginRpc`] 构造，其余不变（`access: "host"` 的向量始终经 Host 适配器）
    fn new(access: &str, via_plugin_adapter: bool) -> Self {
        let (frame_tx, frames) = mpsc::unbounded_channel();
        let transport = Arc::new(HarnessTransport {
            tx: frame_tx,
            down: AtomicBool::new(false),
        });
        let endpoint = match (access, via_plugin_adapter) {
            ("host", _) => RpcEndpoint::new(
                Arc::new(HostTransport::new(transport.clone())),
                RpcConfig::default(),
            ),
            (_, true) => PluginRpc::with_transport(transport.clone(), "vec").into_endpoint(),
            (_, false) => RpcEndpoint::new(transport.clone(), RpcConfig::default()),
        };
        let (events_tx, events) = mpsc::unbounded_channel();
        Self {
            endpoint,
            transport,
            frames,
            events,
            events_tx,
            calls: HashMap::new(),
            requests: HashMap::new(),
            heartbeats: HashMap::new(),
        }
    }

    fn emit(&self, event: Event) {
        let _ = self.events_tx.send(event);
    }

    fn request(&self, route_id: &str) -> Result<&IncomingRequest, String> {
        self.requests
            .get(route_id)
            .ok_or_else(|| format!("no held incoming request for route {route_id:?}"))
    }

    /// `call` 的参数先解码成核心的入参；非字符串 id 在这一步就被拒绝（Rust 的入参是 String）
    fn call(&mut self, arg: &Value) -> Result<(), String> {
        let raw = opt_str(arg, "raw", false)?;
        let id = match arg.get("id") {
            Some(Value::String(s)) => s.clone(),
            Some(other) => {
                self.emit(Event::Settled {
                    raw,
                    id: other.to_string(),
                    result: Err(CallError::InvalidInput("id must be a string".into())),
                });
                return Ok(());
            }
            None => return Err("call needs an id".into()),
        };
        let request = CallRequest {
            target: arg["target"]
                .as_str()
                .ok_or("call needs a target")?
                .to_string(),
            method: arg["method"]
                .as_str()
                .ok_or("call needs a method")?
                .to_string(),
            params: arg.get("params").cloned().unwrap_or(Value::Null),
            id: id.clone(),
            raw: raw.clone(),
            timeout: arg["timeoutMs"].as_u64().map(Duration::from_millis),
            binary: binary_of(arg)?,
        };
        let stream = arg["stream"].as_bool().unwrap_or(false);
        let started = if stream {
            self.endpoint.call_streaming(request).map(Spawn::Stream)
        } else {
            self.endpoint.call_with(request).map(Spawn::Plain)
        };
        let key = raw.clone().unwrap_or_else(|| id.clone());
        match started {
            Err(error) => self.emit(Event::Settled {
                raw,
                id,
                result: Err(error),
            }),
            Ok(spawn) => {
                let events_tx = self.events_tx.clone();
                let task = tokio::spawn(async move {
                    match spawn {
                        Spawn::Plain(future) => {
                            let result = future.await;
                            let _ = events_tx.send(Event::Settled { raw, id, result });
                        }
                        Spawn::Stream(mut stream) => {
                            while let Some(event) = stream.next().await {
                                match event {
                                    StreamEvent::Progress(progress) => {
                                        let _ = events_tx.send(Event::Progress(progress));
                                    }
                                    StreamEvent::Final(result) => {
                                        let _ = events_tx.send(Event::Settled { raw, id, result });
                                        break;
                                    }
                                }
                            }
                        }
                    }
                });
                self.calls.insert(key, task);
            }
        }
        Ok(())
    }

    async fn recv(&mut self, spec: &Value) -> Result<(), String> {
        let frame = frame_from(spec)?;
        match self.endpoint.on_frame(frame).await {
            Inbound::Request(ctx) => {
                let event = Event::Request {
                    route_id: ctx.route_id().to_string(),
                    source: ctx.source().map(str::to_string),
                    id: ctx.id().clone(),
                    method: ctx.method().to_string(),
                    params: ctx.params().clone(),
                    binary: ctx.binary().cloned(),
                };
                let route_id = ctx.route_id().to_string();
                self.requests.insert(route_id, ctx);
                self.emit(event);
            }
            Inbound::Notification(notification) => self.emit(Event::Notification {
                method: notification.method().to_string(),
                params: notification.params().clone(),
                source: notification.source().map(str::to_string),
                binary: notification.payload().binary.clone(),
            }),
            // 默认适配层对未命中帧一律丢弃，所以它不产生输出
            Inbound::CancelRequested(route_id) => self.emit(Event::CancelRequested(route_id)),
            Inbound::Consumed | Inbound::Unmatched(_) => {}
        }
        Ok(())
    }

    async fn step(&mut self, when: &Value) -> Result<(), String> {
        let entries: Vec<(&String, &Value)> = when
            .as_object()
            .map(|m| m.iter().collect())
            .unwrap_or_default();
        let (action, arg) = match entries.as_slice() {
            [(action, arg)] => (*action, *arg),
            _ => {
                return Err(format!(
                    "`when` must contain exactly one action, got {when}"
                ))
            }
        };
        let str_field = |name: &str| {
            arg[name]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| format!("{action} needs {name}"))
        };
        match action.as_str() {
            "call" => self.call(arg)?,
            "notify" => {
                let target = str_field("target")?;
                let method = str_field("method")?;
                let params = arg.get("params").cloned().unwrap_or(Value::Null);
                self.endpoint
                    .notify_binary(&target, &method, params, binary_of(arg)?)
                    .await
                    .map_err(|e| format!("notify failed: {e}"))?;
            }
            "cancel" => {
                let raw = str_field("raw")?;
                self.endpoint.cancel(&raw);
            }
            "abandon" => {
                let raw = str_field("raw")?;
                self.calls
                    .remove(&raw)
                    .ok_or_else(|| format!("no in-flight call keyed {raw:?}"))?
                    .abort();
            }
            "recv" => self.recv(arg).await?,
            "waitMs" => {
                let ms = arg.as_u64().ok_or("waitMs needs a number")?;
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            "disconnect" => self.endpoint.on_disconnected(),
            "transportDown" => self.transport.down.store(true, Ordering::SeqCst),
            "transportUp" => self.transport.down.store(false, Ordering::SeqCst),
            "respond" => {
                let route_id = str_field("routeId")?;
                let ctx = self.request(&route_id)?;
                let binary = binary_of(arg)?;
                let result = match (arg.get("result"), arg.get("error")) {
                    (Some(result), None) => ctx.respond_binary(result.clone(), binary).await,
                    (None, Some(error)) => {
                        let code = error["code"].as_i64().ok_or("respond error needs a code")?;
                        let message = error["message"]
                            .as_str()
                            .ok_or("respond error needs a message")?;
                        ctx.respond_error(code, message.to_string(), error.get("data").cloned())
                            .await
                    }
                    _ => return Err("respond needs exactly one of result / error".into()),
                };
                // 第二次 final 被拦截是向量刻意构造的情形（规范 RE-2），其它失败才算错
                if let Err(e) = result {
                    if e != melon_rpc::RespondError::AlreadyFinal {
                        return Err(format!("respond failed: {e}"));
                    }
                }
            }
            "respondRaw" => {
                let route_id = str_field("routeId")?;
                let payload = payload_from(arg)?;
                if let Some(ctx) = self.requests.get(&route_id) {
                    if let Err(e) = ctx.respond_payload(payload).await {
                        if e != melon_rpc::RespondError::AlreadyFinal {
                            return Err(format!("respondRaw failed: {e}"));
                        }
                    }
                } else {
                    self.endpoint
                        .respond_raw(&route_id, payload)
                        .await
                        .map_err(|e| format!("respondRaw failed: {e}"))?;
                }
            }
            "progress" => {
                let route_id = str_field("routeId")?;
                let payload = payload_from(arg)?;
                let ext = ext_of(arg)?;
                if let Some(ctx) = self.requests.get(&route_id) {
                    ctx.progress(payload, ext)
                        .await
                        .map_err(|e| format!("progress failed: {e}"))?;
                } else {
                    self.endpoint
                        .progress_raw(&route_id, payload, ext)
                        .await
                        .map_err(|e| format!("progress failed: {e}"))?;
                }
            }
            "heartbeatStart" => {
                let route_id = str_field("routeId")?;
                let handle = self.request(&route_id)?.heartbeat();
                self.heartbeats.insert(route_id, handle);
            }
            "heartbeatStop" => {
                let route_id = str_field("routeId")?;
                self.heartbeats
                    .remove(&route_id)
                    .ok_or_else(|| format!("no heartbeat for route {route_id:?}"))?;
            }
            "drop" => {
                let route_id = str_field("routeId")?;
                self.requests
                    .remove(&route_id)
                    .ok_or_else(|| format!("no held incoming request for route {route_id:?}"))?;
            }
            other => return Err(format!("endpoint vectors do not support action {other:?}")),
        }
        Ok(())
    }

    /// 入站帧处理返回后，让其它任务跑到没有新的进展为止
    async fn quiesce(&mut self) {
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
    }

    fn drain_frames(&mut self) -> Vec<Frame> {
        let mut out = Vec::new();
        while let Ok(frame) = self.frames.try_recv() {
            out.push(frame);
        }
        out
    }

    fn drain_events(&mut self) -> Vec<Event> {
        let mut out = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            out.push(event);
        }
        out
    }
}

/// 期望里的 binaryB64 与实际 binary 是否一致；未写表示必须没有 binary。
fn binary_matches(want: &Value, binary: Option<&Bytes>) -> Result<bool, String> {
    match want.get("binaryB64") {
        None | Some(Value::Null) => Ok(binary.is_none()),
        Some(Value::String(s)) => {
            let want = base64_decode(s);
            Ok(binary.map(|b| b.as_ref()) == Some(want.as_slice()))
        }
        Some(other) => Err(format!(
            "binaryB64 expectation must be a string, got {other}"
        )),
    }
}

/// 单条期望能否由这个事件满足
fn event_matches(event: &Event, expected: &Value) -> Result<bool, String> {
    if let Some(want) = expected.get("settled") {
        let Event::Settled { raw, id, result } = event else {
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
        let outcome = want["outcome"].as_str().ok_or("settled needs an outcome")?;
        match (result, outcome) {
            (Ok(output), "ok") => {
                if let Some(want_result) = want.get("result") {
                    if &output.result != want_result {
                        return Err(format!(
                            "result: expected {want_result}, got {}",
                            output.result
                        ));
                    }
                }
                if !binary_matches(want, output.binary.as_ref())? {
                    return Ok(false);
                }
            }
            (Err(CallError::Rpc(error)), "rpcError") => {
                let code_differs = want.get("code").and_then(Value::as_i64) != Some(error.code);
                let message_differs = want
                    .get("message")
                    .and_then(Value::as_str)
                    .is_some_and(|message| message != error.message);
                let data_differs = want
                    .get("data")
                    .is_some_and(|data| Some(data) != error.data.as_ref());
                if code_differs || message_differs || data_differs {
                    return Ok(false);
                }
            }
            (Err(error), kind) if error.kind() == kind => {}
            _ => return Ok(false),
        }
        return Ok(true);
    }
    if let Some(want) = expected.get("progress") {
        let Event::Progress(progress) = event else {
            return Ok(false);
        };
        if let Some(want_raw) = opt_str(want, "raw", false)? {
            if progress.raw != want_raw {
                return Ok(false);
            }
        }
        return expect_payload(
            &progress.payload.body,
            progress.payload.binary.as_ref(),
            &progress.ext,
            want,
        )
        .map(|_| true);
    }
    if let Some(want) = expected.get("request") {
        let Event::Request {
            route_id,
            source,
            id,
            method,
            params,
            binary,
        } = event
        else {
            return Ok(false);
        };
        if opt_str(want, "routeId", false)?.as_deref() != Some(route_id.as_str()) {
            return Ok(false);
        }
        if let Some(want_source) = opt_str(want, "source", false)? {
            if source.as_deref() != Some(want_source.as_str()) {
                return Ok(false);
            }
        }
        if let Some(want_id) = want.get("id") {
            if id != want_id {
                return Ok(false);
            }
        }
        if want.get("method").and_then(Value::as_str) != Some(method.as_str()) {
            return Ok(false);
        }
        if let Some(want_params) = want.get("params") {
            if params != want_params {
                return Ok(false);
            }
        }
        return binary_matches(want, binary.as_ref());
    }
    if let Some(want) = expected.get("notification") {
        let Event::Notification {
            method,
            params,
            source,
            binary,
        } = event
        else {
            return Ok(false);
        };
        if want.get("method").and_then(Value::as_str) != Some(method.as_str()) {
            return Ok(false);
        }
        if let Some(want_params) = want.get("params") {
            if params != want_params {
                return Ok(false);
            }
        }
        if let Some(want_source) = opt_str(want, "source", false)? {
            if source.as_deref() != Some(want_source.as_str()) {
                return Ok(false);
            }
        }
        return binary_matches(want, binary.as_ref());
    }
    if let Some(want) = expected.get("cancelRequested") {
        let Event::CancelRequested(route_id) = event else {
            return Ok(false);
        };
        return Ok(opt_str(want, "routeId", false)?.as_deref() == Some(route_id.as_str()));
    }
    Err(format!("unsupported expectation {expected}"))
}

fn describe_event(event: &Event) -> String {
    match event {
        Event::Settled { raw, id, result } => format!(
            "settled raw={raw:?} id={id:?} {}",
            match result {
                Ok(_) => "ok".to_string(),
                Err(e) => e.kind().to_string(),
            }
        ),
        Event::Progress(p) => format!("progress raw={:?}", p.raw),
        Event::Request {
            route_id, method, ..
        } => format!("request {route_id:?} {method}"),
        Event::Notification { method, .. } => format!("notification {method}"),
        Event::CancelRequested(route_id) => format!("cancelRequested {route_id:?}"),
    }
}

/// 同一步内 `tx` 之间保序，其它输出与 `tx` 之间不比序
fn check_step(frames: &[Frame], events: &[Event], then: &[Value]) -> Result<(), String> {
    let frame_text = |frame: &Frame| {
        format!(
            "target={:?} source={:?} route_id={:?} mode={:?} body={:?}",
            frame.header.target,
            frame.header.source,
            frame.header.route_id,
            frame.header.mode,
            String::from_utf8_lossy(&frame.body)
        )
    };
    let events_text = || {
        events
            .iter()
            .map(describe_event)
            .collect::<Vec<_>>()
            .join(" | ")
    };
    let mut frame_index = 0;
    let mut used = vec![false; events.len()];
    for expected in then {
        if let Some(want) = expected.get("tx") {
            let actual = frames
                .get(frame_index)
                .ok_or_else(|| format!("missing tx frame {want:?}; frames seen: none left"))?;
            expect_frame(actual, want)
                .map_err(|e| format!("tx frame {e}; actual {}", frame_text(actual)))?;
            frame_index += 1;
        } else {
            let mut hit = false;
            for (index, event) in events.iter().enumerate() {
                if used[index] {
                    continue;
                }
                if event_matches(event, expected)? {
                    used[index] = true;
                    hit = true;
                    break;
                }
            }
            if !hit {
                return Err(format!(
                    "no event satisfies {expected:?}; events seen: {}",
                    events_text()
                ));
            }
        }
    }
    if frame_index != frames.len() {
        return Err(format!(
            "unexpected tx frames: {}",
            frames[frame_index..]
                .iter()
                .map(frame_text)
                .collect::<Vec<_>>()
                .join(" ; ")
        ));
    }
    if let Some(unused) = used
        .iter()
        .zip(events)
        .find(|(used, _)| !**used)
        .map(|(_, event)| event)
    {
        return Err(format!("unexpected event {}", describe_event(unused)));
    }
    Ok(())
}

async fn run_endpoint_vector(vector: &Value, via_plugin_adapter: bool) -> Result<(), String> {
    let access = vector["access"].as_str().unwrap_or("plugin");
    let mut harness = Harness::new(access, via_plugin_adapter);
    for (index, step) in vector["steps"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .enumerate()
    {
        harness
            .step(&step["when"])
            .await
            .map_err(|e| format!("step {}: {e}", index + 1))?;
        harness.quiesce().await;
        let frames = harness.drain_frames();
        let events = harness.drain_events();
        let then = step["then"].as_array().cloned().unwrap_or_default();
        check_step(&frames, &events, &then).map_err(|e| format!("step {}: {e}", index + 1))?;
    }
    Ok(())
}

fn run_group(role: &str, runner: impl Fn(&Value) -> Result<(), String>) {
    let vectors = load_vectors();
    let selected: Vec<_> = vectors.iter().filter(|(group, _)| *group == role).collect();
    assert!(!selected.is_empty(), "no vectors found for role {role}");
    let mut failures = Vec::new();
    for (group, vector) in selected {
        let id = vector["id"].as_str().unwrap_or("?");
        if let Err(e) = runner(vector) {
            failures.push(format!("{id} [{group}]: {e}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{role} vectors failed:\n{}",
        failures.join("\n")
    );
}

/// 每条向量一个全新的运行时：时钟从 0 开始且暂停，只有 sleep 会推动它
fn with_paused_clock(vector: &Value, via_plugin_adapter: bool) -> Result<(), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime")
        .block_on(run_endpoint_vector(vector, via_plugin_adapter))
}

/// 规范 A11：`access: "plugin"` 的向量经 stdio 插件适配器再跑一遍
fn with_plugin_adapter(vector: &Value) -> Result<(), String> {
    if vector["access"].as_str().unwrap_or("plugin") == "host" {
        return Ok(());
    }
    with_paused_clock(vector, true)
}

#[test]
fn codec_vectors() {
    run_group("codec", |vector| {
        let mut buf = BytesMut::new();
        let steps = vector["steps"].as_array().cloned().unwrap_or_default();
        for (index, step) in steps.iter().enumerate() {
            let label = format!("step {}", index + 1);
            let then = step["then"].as_array().cloned().unwrap_or_default();
            run_codec_step(&step["when"], &mut buf)
                .and_then(|got| check_codec_step(&got, &then, &label))?;
        }
        Ok(())
    })
}

#[test]
fn caller_vectors() {
    run_group("caller", |vector| with_paused_clock(vector, false))
}

#[test]
fn responder_vectors() {
    run_group("responder", |vector| with_paused_clock(vector, false))
}

#[test]
fn caller_vectors_through_plugin_adapter() {
    run_group("caller", with_plugin_adapter)
}

#[test]
fn responder_vectors_through_plugin_adapter() {
    run_group("responder", with_plugin_adapter)
}
