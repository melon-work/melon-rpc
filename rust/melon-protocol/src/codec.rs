use bytes::{Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::ProtocolError;
use crate::frame::{Frame, FrameHeader};

/// 单帧裸数据载荷上限（未公开的设计文档 §4.1：`Binary-Length <= 8MiB`）
pub const MAX_BINARY_LENGTH: u64 = 8 * 1024 * 1024;
/// 帧总载荷上限：JSON + 裸数据合计（16MiB WS 单帧限减去头部余量；
/// 无 Binary-Length 的纯 JSON 帧不受此限约束——与既有行为一致）
pub const MAX_FRAME_PAYLOAD: u64 = 16 * 1024 * 1024 - 4096;

/// 帧头名集中定义（未公开的设计文档 §1：现状为 encode/parse 内联字符串，本方案起集中化）
pub mod headers {
    pub const CONTENT_LENGTH: &str = "Content-Length";
    pub const BINARY_LENGTH: &str = "Binary-Length";
    pub const TARGET: &str = "Target";
    pub const SOURCE: &str = "Source";
    pub const ROUTE_ID: &str = "Route-Id";
    pub const MODE: &str = "Mode";
}

pub struct Codec;

impl Decoder for Codec {
    type Item = Frame;
    type Error = ProtocolError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // Find the end of the header section (double CRLF)
        let header_end = match find_header_end(src) {
            Some(end) => end,
            None => return Ok(None),
        };

        // 先以不可变借用方式解析 header（不修改 src），避免 split_to + unsplit 导致字节顺序错乱。
        // 注意：BytesMut::unsplit 是把参数追加到 self 末尾（append 行为），而非放回前面。
        // 若先 split_to(header_end) 再在 body 不足时 src.unsplit(header_bytes)，
        // 会把 header 错误地接到 body 后面（src = [部分body][header]），
        // 导致下次 decode 在错误位置找到 \r\n\r\n，触发 "Missing Content-Length header" 错误。
        // 此 bug 仅在流式分块读取（FramedRead + stdio/TCP）时触发，WS 模式一次性看到完整帧不受影响。
        let header_content = &src[..header_end - 4];
        let headers = parse_headers(header_content)?;

        let content_length = headers
            .content_length
            .ok_or_else(|| ProtocolError::Codec("Missing Content-Length header".to_string()))?;

        // 二进制帧上限校验（未公开的设计文档 §4.1）：在等待字节之前报错——超限帧
        // 不应等满（内存无界），且错误必须显式（不得把裸数据当下一帧解析）
        let binary_length = headers.binary_length.unwrap_or(0);
        if binary_length > MAX_BINARY_LENGTH {
            return Err(ProtocolError::Codec(format!(
                "Binary-Length {} exceeds limit {}",
                binary_length, MAX_BINARY_LENGTH
            )));
        }
        if binary_length > 0 && content_length + binary_length > MAX_FRAME_PAYLOAD {
            return Err(ProtocolError::Codec(format!(
                "frame payload {} + {} exceeds limit {}",
                content_length, binary_length, MAX_FRAME_PAYLOAD
            )));
        }

        // Check if we have enough bytes for the body.
        // body 从 header_end 开始，长度为 content_length。
        // 数据不足时不修改 src，等待 FramedRead 读取更多数据后再次调用 decode。
        let body_end = header_end + content_length as usize;
        if src.len() < body_end {
            return Ok(None);
        }
        // 裸数据紧随 body；不足时同样等待（流式分片：stdio/TCP 合法地
        // 可能只有部分 J+B，等待不是错误——见未公开的设计文档 §17.1 验收约束）
        let binary_end = body_end + binary_length as usize;
        if src.len() < binary_end {
            return Ok(None);
        }

        // 现在可以安全地移除 header、body 与裸数据
        let _ = src.split_to(header_end);
        let body = src.split_to(content_length as usize).to_vec();
        let binary = if binary_length > 0 {
            Some(Bytes::from(src.split_to(binary_length as usize).to_vec()))
        } else {
            None
        };

        Ok(Some(Frame {
            header: FrameHeader {
                content_length,
                target: headers.target,
                source: headers.source,
                route_id: headers.route_id,
                mode: headers.mode,
                extensions: headers.extensions,
            },
            body,
            binary,
        }))
    }
}

impl Encoder<Frame> for Codec {
    type Error = ProtocolError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        // Write Content-Length header
        dst.extend_from_slice(
            format!("Content-Length: {}\r\n", frame.header.content_length).as_bytes(),
        );

        // 二进制载荷长度头（空载荷归一化为不写——与 decode 侧 None 对齐）
        if let Some(binary) = &frame.binary {
            if !binary.is_empty() {
                dst.extend_from_slice(format!("Binary-Length: {}\r\n", binary.len()).as_bytes());
            }
        }

        // Write optional headers
        if let Some(target) = &frame.header.target {
            dst.extend_from_slice(format!("Target: {}\r\n", target).as_bytes());
        }
        if let Some(source) = &frame.header.source {
            dst.extend_from_slice(format!("Source: {}\r\n", source).as_bytes());
        }
        if let Some(route_id) = &frame.header.route_id {
            dst.extend_from_slice(format!("Route-Id: {}\r\n", route_id).as_bytes());
        }
        if let Some(mode) = &frame.header.mode {
            dst.extend_from_slice(format!("{}: {}\r\n", headers::MODE, mode.as_str()).as_bytes());
        }
        // 未识别头部原样写回（未公开的设计文档 §1.1：不识别语义 ≠ 丢弃）
        for (name, value) in &frame.header.extensions {
            dst.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }

        // Header terminator
        dst.extend_from_slice(b"\r\n");

        // Body，随后帧尾裸数据
        dst.extend_from_slice(&frame.body);
        if let Some(binary) = &frame.binary {
            if !binary.is_empty() {
                dst.extend_from_slice(binary);
            }
        }

        Ok(())
    }
}

/// Find the position just after the double CRLF that ends the header section.
fn find_header_end(buf: &BytesMut) -> Option<usize> {
    let bytes = buf.as_ref();
    for i in 3..bytes.len() {
        if bytes[i - 3] == b'\r'
            && bytes[i - 2] == b'\n'
            && bytes[i - 1] == b'\r'
            && bytes[i] == b'\n'
        {
            return Some(i + 1);
        }
    }
    None
}

struct ParsedHeaders {
    content_length: Option<u64>,
    binary_length: Option<u64>,
    target: Option<String>,
    source: Option<String>,
    route_id: Option<String>,
    mode: Option<crate::frame::FrameMode>,
    extensions: Vec<(String, String)>,
}

fn parse_headers(content: &[u8]) -> Result<ParsedHeaders, ProtocolError> {
    let mut content_length = None;
    let mut binary_length = None;
    let mut target = None;
    let mut source = None;
    let mut route_id = None;
    let mut mode = None;
    let mut extensions = Vec::new();

    let text = std::str::from_utf8(content)
        .map_err(|e| ProtocolError::Codec(format!("Invalid UTF-8 in header: {}", e)))?;

    for line in text.split("\r\n") {
        if line.is_empty() {
            continue;
        }
        if let Some((key, value)) = line.split_once(": ") {
            match key {
                "Content-Length" => {
                    content_length =
                        Some(value.parse().map_err(|e: std::num::ParseIntError| {
                            ProtocolError::Codec(format!("Invalid Content-Length: {}", e))
                        })?);
                }
                "Binary-Length" => {
                    binary_length = Some(value.parse().map_err(|e: std::num::ParseIntError| {
                        ProtocolError::Codec(format!("Invalid Binary-Length: {}", e))
                    })?);
                }
                "Target" => target = Some(value.to_string()),
                "Source" => source = Some(value.to_string()),
                "Route-Id" => route_id = Some(value.to_string()),
                "Mode" => {
                    // 非法 Mode 值必须显式报错：静默当普通帧会把 cancel 误当调用注册路由
                    mode = Some(crate::frame::FrameMode::parse(value).ok_or_else(|| {
                        ProtocolError::Codec(format!("Invalid Mode header value: {}", value))
                    })?);
                }
                // 未识别头部保留原样（未公开的设计文档 §1.1），重编码时写回
                _ => extensions.push((key.to_string(), value.to_string())),
            }
        }
    }

    Ok(ParsedHeaders {
        content_length,
        binary_length,
        target,
        source,
        route_id,
        mode,
        extensions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 关键回归测试：模拟 FramedRead 分片读取大消息。
    ///
    /// 修复前 bug：body 不足时 `src.unsplit(header_bytes)` 把 header 接到 src 末尾
    /// （BytesMut::unsplit 是 append 行为），导致 buffer = [部分body][header]。
    /// 下次 decode 在 header 部分找到 \r\n\r\n，提取的"header"实际是 [部分body+header片段]，
    /// parse_headers 失败 → "Missing Content-Length header" 错误，recv_loop break 退出。
    ///
    /// 修复后：body 不足时不修改 src，等待 FramedRead 读取更多数据后正确解码。
    /// 此 bug 仅影响 stdio/TCP 流式模式，WS 模式一次性看到完整帧不受影响。
    #[test]
    fn decode_large_frame_split_across_reads() {
        // 模拟实际 bug：LSP textDocumentDidChange 大消息
        // body 3585 字节 + header 43 字节 = 3628 字节（与诊断日志一致）
        let body: Vec<u8> = vec![b'a'; 3585];
        let frame = Frame::with_target("#core-lsp", body.clone());
        let mut full = BytesMut::new();
        Codec.encode(frame, &mut full).unwrap();
        // 验证总大小与日志一致（header 43 + body 3585 = 3628）
        assert_eq!(full.len(), 3628, "expected 43B header + 3585B body = 3628B");

        // 第一次 read：只读到 header + 部分 body（模拟 FramedRead 分片，缓冲区 1024B）
        let first_read_len = 1024;
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&full[..first_read_len]);

        let mut codec = Codec;
        // body 不足应返回 Ok(None)，且不破坏 buffer
        assert!(codec.decode(&mut buf).unwrap().is_none());

        // 第二次 read：追加剩余数据
        buf.extend_from_slice(&full[first_read_len..]);

        // 现在应能正确解码（修复前会报 "Missing Content-Length header"）
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, body);
        assert_eq!(decoded.header.content_length, 3585);
        assert_eq!(decoded.header.target.as_deref(), Some("#core-lsp"));
        assert!(buf.is_empty(), "buffer should be empty after full decode");
    }

    /// body 刚好不够时返回 Ok(None)，且 buffer 保持原始字节顺序，追加后能正确解码。
    /// 覆盖 body 恰好比 Content-Length 少 1 字节的边界情况。
    #[test]
    fn decode_body_one_byte_short() {
        let body = b"{\"hello\":\"world\"}".to_vec();
        let frame = Frame::with_target("#t", body.clone());
        let mut full = BytesMut::new();
        Codec.encode(frame, &mut full).unwrap();

        // 截掉最后一个字节
        let mut buf = BytesMut::from(&full[..full.len() - 1]);
        let mut codec = Codec;
        assert!(codec.decode(&mut buf).unwrap().is_none());

        // 补回最后字节
        buf.extend_from_slice(&full[full.len() - 1..]);
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, body);
    }

    /// 完整帧一次性解码
    #[test]
    fn decode_full_frame() {
        let body = b"{\"method\":\"test\"}".to_vec();
        let frame = Frame::with_target("#core", body.clone());
        let mut buf = BytesMut::new();
        Codec.encode(frame, &mut buf).unwrap();

        let mut codec = Codec;
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, body);
        assert_eq!(decoded.header.target.as_deref(), Some("#core"));
        assert!(buf.is_empty());
    }

    /// header 不完整（缺少 \r\n\r\n）应返回 Ok(None)
    #[test]
    fn decode_incomplete_header() {
        let mut buf = BytesMut::from(&b"Content-Length: 10\r\n"[..]);
        let mut codec = Codec;
        assert!(codec.decode(&mut buf).unwrap().is_none());
        // buffer 应保持不变（"Content-Length: 10\r\n" = 20 字节）
        assert_eq!(buf.len(), 20);
    }

    /// 多帧连续解码：一个 buffer 中包含多个完整帧
    #[test]
    fn decode_multiple_frames_in_buffer() {
        let f1 = Frame::with_target("#a", b"first".to_vec());
        let f2 = Frame::with_target("#b", b"second".to_vec());
        let mut buf = BytesMut::new();
        Codec.encode(f1, &mut buf).unwrap();
        Codec.encode(f2, &mut buf).unwrap();

        let mut codec = Codec;
        let d1 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d1.body, b"first");
        assert_eq!(d1.header.target.as_deref(), Some("#a"));
        let d2 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d2.body, b"second");
        assert_eq!(d2.header.target.as_deref(), Some("#b"));
        assert!(buf.is_empty());
    }

    /// 两帧分片：第一帧完整 + 第二帧部分，追加后第二帧完整
    #[test]
    fn decode_two_frames_split() {
        let f1 = Frame::with_target("#a", b"first".to_vec());
        let f2_body = vec![b'x'; 500];
        let f2 = Frame::with_target("#b", f2_body.clone());
        let mut full = BytesMut::new();
        Codec.encode(f1, &mut full).unwrap();
        Codec.encode(f2, &mut full).unwrap();

        // 第一次 read：第一帧完整 + 第二帧 header + 部分 body
        let mut buf = BytesMut::from(&full[..200]);
        let mut codec = Codec;
        let d1 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d1.body, b"first");
        // 第二帧不完整
        assert!(codec.decode(&mut buf).unwrap().is_none());

        // 追加剩余
        buf.extend_from_slice(&full[200..]);
        let d2 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d2.body, f2_body);
        assert!(buf.is_empty());
    }

    // ── 二进制帧（未公开的设计文档 §4）──

    /// 二进制帧完整 roundtrip：body(纯 JSON) + 任意字节裸数据（含 NUL/非 UTF-8）
    #[test]
    fn binary_frame_roundtrip() {
        let body = br#"{"jsonrpc":"2.0","id":7,"result":{"length":10}}"#.to_vec();
        let binary = Bytes::from(vec![0u8, 0xFF, b'a', 0x00, 0xFE, 1, 2, 3, 4, 5]);
        let frame = Frame::with_target("#core-fs", body.clone()).with_binary(binary.clone());

        let mut buf = BytesMut::new();
        Codec.encode(frame, &mut buf).unwrap();
        let expect_head = b"Content-Length: 47\r\nBinary-Length: 10\r\n".to_vec();
        assert!(buf.starts_with(&expect_head), "head: {:?}", &buf[..40]);

        let mut codec = Codec;
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, body);
        assert_eq!(decoded.binary.as_ref(), Some(&binary));
        assert!(buf.is_empty(), "buffer should be empty after full decode");
    }

    /// 二进制帧流式分片：body 齐而裸数据不足 → Ok(None) 等待，补齐后成功
    ///（stdio/TCP 桥 chunk 不对齐帧边界是合法场景，等待不是错误）
    #[test]
    fn binary_frame_split_across_reads() {
        let body = b"{\"ok\":true}".to_vec();
        let binary = Bytes::from(vec![b'x'; 4096]);
        let frame = Frame::with_target("#t", body.clone()).with_binary(binary.clone());
        let mut full = BytesMut::new();
        Codec.encode(frame, &mut full).unwrap();

        // 截到 body 末尾 + 100 字节裸数据
        let cut = full.len() - 4096 + 100;
        let mut buf = BytesMut::from(&full[..cut]);
        let mut codec = Codec;
        assert!(codec.decode(&mut buf).unwrap().is_none());

        buf.extend_from_slice(&full[cut..]);
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, body);
        assert_eq!(decoded.binary.as_ref(), Some(&binary));
        assert!(buf.is_empty());
    }

    /// Binary-Length 坏值（非数字）必须显式报错，不得把裸数据当下一帧解析
    #[test]
    fn binary_length_invalid_value_errors() {
        let raw = b"Content-Length: 2\r\nBinary-Length: abc\r\n\r\n{}".to_vec();
        let mut buf = BytesMut::from(&raw[..]);
        let mut codec = Codec;
        let err = codec.decode(&mut buf).unwrap_err();
        assert!(err.to_string().contains("Binary-Length"), "got: {}", err);
    }

    /// Binary-Length 超 8MiB 上限：等待字节之前即报错
    #[test]
    fn binary_length_over_limit_errors_immediately() {
        let raw = format!(
            "Content-Length: 2\r\nBinary-Length: {}\r\n\r\n{{}}",
            8 * 1024 * 1024 + 1
        );
        let mut buf = BytesMut::from(raw.as_bytes());
        let mut codec = Codec;
        assert!(codec.decode(&mut buf).is_err());
    }

    /// JSON + 裸数据合计超帧上限：显式报错（16MiB WS 单帧限防护）
    #[test]
    fn frame_payload_over_total_limit_errors() {
        let raw = format!(
            "Content-Length: {}\r\nBinary-Length: {}\r\n\r\n{{}}",
            9 * 1024 * 1024,
            8 * 1024 * 1024
        );
        let mut buf = BytesMut::from(raw.as_bytes());
        let mut codec = Codec;
        assert!(codec.decode(&mut buf).is_err());
    }

    /// Binary-Length: 0 归一化为无载荷（与纯 JSON 帧等价）
    #[test]
    fn binary_length_zero_treated_as_none() {
        let raw = b"Content-Length: 2\r\nBinary-Length: 0\r\n\r\n{}".to_vec();
        let mut buf = BytesMut::from(&raw[..]);
        let mut codec = Codec;
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body, b"{}");
        assert!(decoded.binary.is_none());
    }

    /// 空载荷 with_binary 归一化：编码不写 Binary-Length 头
    #[test]
    fn empty_binary_omits_header() {
        let frame = Frame::with_target("#t", b"{}".to_vec()).with_binary(Bytes::new());
        let mut buf = BytesMut::new();
        Codec.encode(frame, &mut buf).unwrap();
        assert!(buf.starts_with(b"Content-Length: 2\r\nTarget:"));
        let mut codec = Codec;
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert!(decoded.binary.is_none());
    }

    /// 多帧连续含二进制帧：binary 字节不影响后续帧边界
    #[test]
    fn multiple_frames_with_binary() {
        let f1 = Frame::with_target("#a", b"first".to_vec())
            .with_binary(Bytes::from(vec![0u8, 1, 2, 3]));
        let f2 = Frame::with_target("#b", b"second".to_vec());
        let f3 =
            Frame::with_target("#c", b"third".to_vec()).with_binary(Bytes::from(vec![b'z'; 100]));

        let mut buf = BytesMut::new();
        Codec.encode(f1, &mut buf).unwrap();
        Codec.encode(f2, &mut buf).unwrap();
        Codec.encode(f3, &mut buf).unwrap();

        let mut codec = Codec;
        let d1 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d1.binary.as_ref().map(|b| b.len()), Some(4));
        let d2 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(d2.binary.is_none());
        let d3 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(d3.binary.as_ref().map(|b| b.len()), Some(100));
        assert!(buf.is_empty());
    }
}
