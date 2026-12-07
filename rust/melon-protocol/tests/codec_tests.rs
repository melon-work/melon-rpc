use bytes::BytesMut;
use tokio_util::codec::{Decoder, Encoder};

use melon_protocol::{Codec, Frame, FrameHeader};

#[test]
fn test_codec_encode_decode_roundtrip_target_only() {
    let mut codec = Codec;
    let frame = Frame::with_target("plugin-a", b"hello world".to_vec());

    let mut buf = BytesMut::new();
    codec.encode(frame.clone(), &mut buf).unwrap();

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.header.content_length, 11);
    assert_eq!(decoded.header.target, Some("plugin-a".to_string()));
    assert_eq!(decoded.header.source, None);
    assert_eq!(decoded.header.route_id, None);
    assert_eq!(decoded.body, b"hello world");
    assert_eq!(frame, decoded);
}

#[test]
fn test_codec_encode_decode_roundtrip_all_headers() {
    let mut codec = Codec;
    let frame = Frame {
        header: FrameHeader {
            content_length: 5,
            target: Some("target-id".to_string()),
            source: Some("source-id".to_string()),
            route_id: Some("route-uuid".to_string()),
            mode: None,
            extensions: Vec::new(),
        },
        body: b"hello".to_vec(),
        binary: None,
    };

    let mut buf = BytesMut::new();
    codec.encode(frame.clone(), &mut buf).unwrap();

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, frame);
}

#[test]
fn test_codec_encode_decode_no_optional_headers() {
    let mut codec = Codec;
    let frame = Frame {
        header: FrameHeader {
            content_length: 0,
            target: None,
            source: None,
            route_id: None,
            mode: None,
            extensions: Vec::new(),
        },
        body: vec![],
        binary: None,
    };

    let mut buf = BytesMut::new();
    codec.encode(frame.clone(), &mut buf).unwrap();

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, frame);
}

#[test]
fn test_codec_decode_partial_frame() {
    let mut codec = Codec;
    // Only header, no body yet
    let mut buf = BytesMut::from("Content-Length: 10\r\n\r\n");

    let result = codec.decode(&mut buf).unwrap();
    assert!(result.is_none());
    // Buffer should still contain the header since we didn't have enough body bytes
    assert!(buf.len() > 0);
}

#[test]
fn test_codec_decode_partial_header() {
    let mut codec = Codec;
    // Incomplete header (no double CRLF)
    let mut buf = BytesMut::from("Content-Length: 10\r\nTarget: ");

    let result = codec.decode(&mut buf).unwrap();
    assert!(result.is_none());
}

#[test]
fn test_codec_decode_unknown_headers_ignored() {
    let mut codec = Codec;
    let data = b"Content-Length: 5\r\nX-Custom: value\r\nTarget: t\r\n\r\nhello";
    let mut buf = BytesMut::from(&data[..]);

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.header.content_length, 5);
    assert_eq!(decoded.header.target, Some("t".to_string()));
    assert_eq!(decoded.body, b"hello");
}

#[test]
fn test_codec_decode_large_content_length() {
    let mut codec = Codec;
    let body = vec![b'x'; 100_000];
    let frame = Frame::with_target("big-target", body.clone());

    let mut buf = BytesMut::new();
    codec.encode(frame.clone(), &mut buf).unwrap();

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.header.content_length, 100_000);
    assert_eq!(decoded.body, body);
}

#[test]
fn test_codec_multiple_frames_in_buffer() {
    let mut codec = Codec;
    let frame1 = Frame::with_target("a", b"first".to_vec());
    let frame2 = Frame::with_target("b", b"second".to_vec());

    let mut buf = BytesMut::new();
    codec.encode(frame1.clone(), &mut buf).unwrap();
    codec.encode(frame2.clone(), &mut buf).unwrap();

    let decoded1 = codec.decode(&mut buf).unwrap().unwrap();
    let decoded2 = codec.decode(&mut buf).unwrap().unwrap();

    assert_eq!(decoded1, frame1);
    assert_eq!(decoded2, frame2);
    assert!(buf.is_empty());
}

#[test]
fn test_codec_decode_missing_content_length() {
    let mut codec = Codec;
    let mut buf = BytesMut::from("Target: plugin\r\n\r\nbody");

    let result = codec.decode(&mut buf);
    assert!(result.is_err());
}

#[test]
fn test_codec_decode_invalid_content_length() {
    let mut codec = Codec;
    let mut buf = BytesMut::from("Content-Length: abc\r\n\r\n");

    let result = codec.decode(&mut buf);
    assert!(result.is_err());
}

#[test]
fn test_codec_encode_frame_with_route_id() {
    let mut codec = Codec;
    let frame = Frame::with_route_id("route-abc", b"response".to_vec());

    let mut buf = BytesMut::new();
    codec.encode(frame, &mut buf).unwrap();

    let text = String::from_utf8(buf.to_vec()).unwrap();
    assert!(text.contains("Route-Id: route-abc"));
    assert!(text.contains("Content-Length: 8"));
}

#[test]
fn test_codec_encode_frame_with_source_and_target() {
    let mut codec = Codec;
    let frame = Frame::with_source_and_target("#host", "#core-auth", b"ping".to_vec());

    let mut buf = BytesMut::new();
    codec.encode(frame, &mut buf).unwrap();

    let text = String::from_utf8(buf.to_vec()).unwrap();
    assert!(text.contains("Source: #host"));
    assert!(text.contains("Target: #core-auth"));
    assert!(text.contains("Content-Length: 4"));
}

// ════════ 长调用形态（未公开的设计文档 §1）T01：Mode 头与扩展头保留 ════════

#[test]
fn mode_header_roundtrip() {
    for mode in [
        melon_protocol::FrameMode::Notify,
        melon_protocol::FrameMode::Cancel,
        melon_protocol::FrameMode::Heartbeat,
        melon_protocol::FrameMode::Progress,
        melon_protocol::FrameMode::Final,
    ] {
        let frame = melon_protocol::Frame::with_target("#t", b"{}".to_vec()).with_mode(mode);
        let mut buf = bytes::BytesMut::new();
        melon_protocol::Codec.encode(frame, &mut buf).unwrap();
        let text = String::from_utf8_lossy(&buf).to_string();
        assert!(
            text.contains(&format!("\r\nMode: {}\r\n", mode.as_str())),
            "missing Mode in: {}",
            text
        );
        let mut codec = melon_protocol::Codec;
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.header.mode, Some(mode));
        assert!(buf.is_empty());
    }
}

#[test]
fn mode_header_invalid_value_errors() {
    let raw = b"Content-Length: 2\r\nMode: bogus\r\n\r\n{}".to_vec();
    let mut buf = bytes::BytesMut::from(&raw[..]);
    let mut codec = melon_protocol::Codec;
    let err = codec.decode(&mut buf).unwrap_err();
    assert!(err.to_string().contains("Invalid Mode"), "got: {}", err);
}

#[test]
fn unknown_extension_headers_preserved_and_reencoded() {
    // 未知头经 decode 保留、再 encode 完整写回（未公开的设计文档 §1.1：不识别语义 ≠ 丢弃）
    let raw = b"Content-Length: 2\r\nTarget: #t\r\nX-Trace: abc\r\nX-Dup: 1\r\nX-Dup: 2\r\n\r\n{}"
        .to_vec();
    let mut buf = bytes::BytesMut::from(&raw[..]);
    let mut codec = melon_protocol::Codec;
    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.header.target.as_deref(), Some("#t"));
    assert_eq!(
        decoded.header.extensions,
        vec![
            ("X-Trace".to_string(), "abc".to_string()),
            ("X-Dup".to_string(), "1".to_string()),
            ("X-Dup".to_string(), "2".to_string()),
        ]
    );
    // 重编码后再次解码，扩展头与值完整保留（重复不丢）
    let mut out = bytes::BytesMut::new();
    codec.encode(decoded, &mut out).unwrap();
    let re = codec.decode(&mut out).unwrap().unwrap();
    assert_eq!(
        re.header.extensions,
        vec![
            ("X-Trace".to_string(), "abc".to_string()),
            ("X-Dup".to_string(), "1".to_string()),
            ("X-Dup".to_string(), "2".to_string()),
        ]
    );
}

#[test]
fn mode_with_binary_and_empty_body_roundtrip() {
    // 空 body + binary + progress Mode：Mode 与载荷正交（未公开的设计文档 §0.2 原则 2）
    let frame = melon_protocol::Frame::with_route_id("t:raw", Vec::new())
        .with_mode(melon_protocol::FrameMode::Progress)
        .with_binary(bytes::Bytes::from(vec![1, 2, 3]));
    let mut buf = bytes::BytesMut::new();
    melon_protocol::Codec.encode(frame, &mut buf).unwrap();
    let mut codec = melon_protocol::Codec;
    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert!(decoded.body.is_empty());
    assert_eq!(
        decoded.header.mode,
        Some(melon_protocol::FrameMode::Progress)
    );
    assert_eq!(decoded.header.route_id.as_deref(), Some("t:raw"));
    assert_eq!(decoded.binary.as_ref().map(|b| b.len()), Some(3));
}
