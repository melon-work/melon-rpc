//! 共享测试向量的 codec 组（K 系列）。
//!
//! 向量数据在 `test-tools/rpc-vectors/`，是 Rust 与 TS 两端共读的唯一来源。
//! 本测试把其中 `role = codec` 的向量逐条跑在 melon-protocol 的 `Codec` 上：规范见
//! `未公开的设计文档` §6，向量格式见向量目录下的 README.md。
//!
//! 不引入任何新依赖：base64 用文件内的最小实现。

use std::path::PathBuf;

use bytes::{Bytes, BytesMut};
use melon_protocol::{Codec, Frame, FrameHeader, FrameMode};
use serde_json::Value;
use tokio_util::codec::{Decoder, Encoder};

/// 期望值里的通配符：该字段取任意值（含不存在）
const ANY: &str = "*";

fn vectors_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-tools/rpc-vectors")
}

fn load_codec_vectors() -> Vec<Value> {
    let path = vectors_dir().join("codec.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("vector file {} must exist: {e}", path.display()));
    let doc: Value = serde_json::from_str(&text).expect("codec.json must be valid JSON");
    assert_eq!(doc["schema"], "melon-rpc-vectors/1", "unexpected vector schema");
    doc["vectors"]
        .as_array()
        .expect("codec.json must contain a vectors array")
        .clone()
}

// ── base64（标准字母表，带填充）──

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(B64_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(B64_ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { B64_ALPHABET[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { B64_ALPHABET[n as usize & 63] as char } else { '=' });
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

// ── 向量的帧表示 ──

/// 读取一个头字段。期望里允许 "*"；入站帧里不允许。
fn opt_str(spec: &Value, key: &str, allow_any: bool) -> Result<Option<String>, String> {
    match spec.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            if s == ANY && !allow_any {
                return Err(format!("wildcard \"*\" is only allowed in expectations, found in {key}"));
            }
            Ok(Some(s.clone()))
        }
        Some(other) => Err(format!("field {key} must be a string, got {other}")),
    }
}

/// 向量帧表示 → Frame（入站方向：喂给 codec 的字节、或待编码的帧）
fn frame_from(spec: &Value) -> Result<Frame, String> {
    let body: Vec<u8> = match (spec.get("body"), spec.get("bodyJson")) {
        (Some(Value::String(s)), _) => s.as_bytes().to_vec(),
        (_, Some(v)) => serde_json::to_vec(v).map_err(|e| e.to_string())?,
        _ => Vec::new(),
    };
    let binary = match spec.get("binaryB64") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(Bytes::from(base64_decode(s))),
        Some(other) => return Err(format!("binaryB64 must be a string, got {other}")),
    };
    let mut extensions = Vec::new();
    if let Some(pairs) = spec.get("ext") {
        let pairs = pairs
            .as_array()
            .ok_or_else(|| format!("ext must be an array of [name, value], got {pairs}"))?;
        for pair in pairs {
            let pair = pair.as_array().filter(|p| p.len() == 2).ok_or("ext entries must be [name, value]")?;
            extensions.push((
                pair[0].as_str().ok_or("ext name must be a string")?.to_string(),
                pair[1].as_str().ok_or("ext value must be a string")?.to_string(),
            ));
        }
    }
    let mode = match opt_str(spec, "mode", false)? {
        None => None,
        Some(s) => Some(FrameMode::parse(&s).ok_or_else(|| format!("unknown Mode in vector: {s}"))?),
    };
    Ok(Frame {
        header: FrameHeader {
            content_length: body.len() as u64,
            target: opt_str(spec, "target", false)?,
            source: opt_str(spec, "source", false)?,
            route_id: opt_str(spec, "routeId", false)?,
            mode,
            extensions,
        },
        body,
        binary,
    })
}

/// 入站帧的字节：按 codec 的规范编码形生成
fn bytes_of(spec: &Value) -> Result<Vec<u8>, String> {
    let frame = frame_from(spec)?;
    let mut out = BytesMut::new();
    Codec.encode(frame, &mut out).map_err(|e| format!("encode failed: {e}"))?;
    Ok(out.to_vec())
}

/// 比较 codec 解出的帧与期望帧。未写的头表示该头不存在；"*" 表示任意。
fn check_decoded(actual: &Frame, expected: &Value) -> Result<(), String> {
    fn header(actual: &Option<String>, expected: Option<&Value>, name: &str) -> Result<(), String> {
        match expected {
            None | Some(Value::Null) => {
                if actual.is_some() {
                    return Err(format!("{name} must be absent, got {actual:?}"));
                }
            }
            Some(Value::String(s)) if s == ANY => {}
            Some(Value::String(s)) => {
                if actual.as_deref() != Some(s.as_str()) {
                    return Err(format!("{name}: expected {s:?}, got {actual:?}"));
                }
            }
            Some(other) => return Err(format!("{name} expectation must be a string, got {other}")),
        }
        Ok(())
    }

    header(&actual.header.target, expected.get("target"), "Target")?;
    header(&actual.header.source, expected.get("source"), "Source")?;
    header(&actual.header.route_id, expected.get("routeId"), "Route-Id")?;
    let mode = actual.header.mode.map(|m| m.as_str().to_string());
    header(&mode, expected.get("mode"), "Mode")?;

    match expected.get("ext") {
        None | Some(Value::Null) => {
            if !actual.header.extensions.is_empty() {
                return Err(format!("extensions must be empty, got {:?}", actual.header.extensions));
            }
        }
        Some(Value::Array(pairs)) => {
            let want: Vec<(String, String)> = pairs
                .iter()
                .map(|p| (p[0].as_str().unwrap_or_default().to_string(), p[1].as_str().unwrap_or_default().to_string()))
                .collect();
            if actual.header.extensions != want {
                return Err(format!("ext: expected {want:?}, got {:?}", actual.header.extensions));
            }
        }
        Some(other) => return Err(format!("ext expectation must be an array, got {other}")),
    }

    let body_text = String::from_utf8_lossy(&actual.body).into_owned();
    match (expected.get("body"), expected.get("bodyJson")) {
        (Some(Value::String(s)), _) if s == ANY => {}
        (Some(Value::String(s)), _) => {
            if actual.body != s.as_bytes() {
                return Err(format!("body: expected {s:?}, got {body_text:?}"));
            }
        }
        (_, Some(want)) => {
            let got: Value = serde_json::from_slice(&actual.body)
                .map_err(|_| format!("body is not JSON: {body_text:?}"))?;
            if got != *want {
                return Err(format!("bodyJson: expected {want}, got {got}"));
            }
        }
        _ => {
            if !actual.body.is_empty() {
                return Err(format!("body must be empty, got {} bytes: {body_text:?}", actual.body.len()));
            }
        }
    }

    match expected.get("binaryB64") {
        None | Some(Value::Null) => {
            if actual.binary.is_some() {
                return Err("binary must be absent".to_string());
            }
        }
        Some(Value::String(s)) => {
            let want = base64_decode(s);
            let got = actual.binary.as_deref().map(|b| b.as_ref()).unwrap_or(&[]);
            if got != want.as_slice() {
                return Err(format!("binary: expected {want:?}, got {got:?}"));
            }
        }
        Some(other) => return Err(format!("binaryB64 expectation must be a string, got {other}")),
    }
    Ok(())
}

// ── runner ──

/// 一步动作的可观测输出
enum Output {
    Decoded(Frame),
    CodecError(String),
    Encoded(Vec<u8>),
}

fn run_step(when: &Value, buf: &mut BytesMut) -> Result<Vec<Output>, String> {
    let entries: Vec<(&String, &Value)> = when.as_object().map(|m| m.iter().collect()).unwrap_or_default();
    let (action, arg) = match entries.as_slice() {
        [(action, arg)] => (*action, *arg),
        _ => return Err(format!("a step's `when` must contain exactly one action, got {when}")),
    };
    match action.as_str() {
        "encode" => Ok(vec![Output::Encoded(bytes_of(arg)?)]),
        "feed" => {
            let text = arg["bytesB64"].as_str().ok_or("feed needs a bytesB64 string")?;
            buf.extend_from_slice(&base64_decode(text));
            let mut produced = Vec::new();
            loop {
                let mut codec = Codec;
                match codec.decode(buf) {
                    Ok(Some(frame)) => produced.push(Output::Decoded(frame)),
                    Ok(None) => break,
                    Err(e) => {
                        // 出错后缓冲不再可信：清空；每个 codecError 用例都从空缓冲开始
                        buf.clear();
                        produced.push(Output::CodecError(e.to_string()));
                        break;
                    }
                }
            }
            Ok(produced)
        }
        other => Err(format!("codec vectors do not support action {other:?}")),
    }
}

fn check_outputs(got: &[Output], then: &[Value], label: &str) -> Result<(), String> {
    let describe = |o: &Output| match o {
        Output::Decoded(_) => "a decoded frame".to_string(),
        Output::CodecError(m) => format!("codec error {m:?}"),
        Output::Encoded(b) => format!("encoded bytes, {} bytes", b.len()),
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
                Output::Decoded(decoded) => check_decoded(decoded, frame).map_err(|e| format!("{label}: {e}"))?,
                other => return Err(format!("{label}: expected a decoded frame, got {}", describe(other))),
            }
        } else if let Some(Value::String(needle)) = expected.get("codecError") {
            match actual {
                Output::CodecError(msg) if msg.contains(needle.as_str()) => {}
                other => {
                    return Err(format!(
                        "{label}: codec error should contain {needle:?}, got {}",
                        describe(other)
                    ))
                }
            }
        } else if let Some(Value::String(want)) = expected.get("bytesB64") {
            match actual {
                Output::Encoded(bytes) if base64_encode(bytes) == *want => {}
                other => return Err(format!("{label}: encoded bytes differ from {want}, got {}", describe(other))),
            }
        } else {
            return Err(format!("{label}: unsupported expectation {expected}"));
        }
    }
    Ok(())
}

#[test]
fn codec_vectors() {
    let vectors = load_codec_vectors();
    assert!(!vectors.is_empty(), "codec.json must contain vectors");
    let mut failures = Vec::new();
    for vector in &vectors {
        let id = vector["id"].as_str().unwrap_or("?").to_string();
        if vector["role"].as_str() != Some("codec") {
            failures.push(format!("{id}: role must be codec"));
            continue;
        }
        let mut buf = BytesMut::new();
        for (index, step) in vector["steps"].as_array().cloned().unwrap_or_default().iter().enumerate() {
            let label = format!("{id} step {}", index + 1);
            let then = step["then"].as_array().cloned().unwrap_or_default();
            let outcome = run_step(&step["when"], &mut buf).and_then(|got| check_outputs(&got, &then, &label));
            if let Err(e) = outcome {
                failures.push(e);
                break;
            }
        }
    }
    assert!(failures.is_empty(), "codec vectors failed:\n{}", failures.join("\n"));
}
