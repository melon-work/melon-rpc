use melon_protocol::{Frame, FrameHeader};

#[test]
fn test_frame_with_target() {
    let body = b"hello".to_vec();
    let frame = Frame::with_target("plugin-a", body.clone());

    assert_eq!(frame.header.content_length, 5);
    assert_eq!(frame.header.target, Some("plugin-a".to_string()));
    assert_eq!(frame.header.source, None);
    assert_eq!(frame.header.route_id, None);
    assert_eq!(frame.body, body);
}

#[test]
fn test_frame_with_route_id() {
    let body = b"response body".to_vec();
    let frame = Frame::with_route_id("route-123", body.clone());

    assert_eq!(frame.header.content_length, 13);
    assert_eq!(frame.header.target, None);
    assert_eq!(frame.header.source, None);
    assert_eq!(frame.header.route_id, Some("route-123".to_string()));
    assert_eq!(frame.body, body);
}

#[test]
fn test_frame_with_source_and_target() {
    let body = b"host request".to_vec();
    let frame = Frame::with_source_and_target("#host", "#core-auth", body.clone());

    assert_eq!(frame.header.content_length, 12);
    assert_eq!(frame.header.target, Some("#core-auth".to_string()));
    assert_eq!(frame.header.source, Some("#host".to_string()));
    assert_eq!(frame.header.route_id, None);
    assert_eq!(frame.body, body);
}

#[test]
fn test_frame_with_source_and_route_id() {
    let body = b"host response".to_vec();
    let frame = Frame::with_source_and_route_id("#host", "route-456", body.clone());

    assert_eq!(frame.header.content_length, 13);
    assert_eq!(frame.header.target, None);
    assert_eq!(frame.header.source, Some("#host".to_string()));
    assert_eq!(frame.header.route_id, Some("route-456".to_string()));
    assert_eq!(frame.body, body);
}

#[test]
fn test_frame_content_length_auto_calculation_empty_body() {
    let frame = Frame::with_target("target", vec![]);
    assert_eq!(frame.header.content_length, 0);
    assert_eq!(frame.body.len(), 0);
}

#[test]
fn test_frame_content_length_large_body() {
    let large_body = vec![0u8; 10_000_000];
    let frame = Frame::with_target("target", large_body.clone());
    assert_eq!(frame.header.content_length, 10_000_000);
    assert_eq!(frame.body.len(), 10_000_000);
}

#[test]
fn test_frame_with_string_target() {
    let body = b"test".to_vec();
    let frame = Frame::with_target(String::from("plugin-b"), body);
    assert_eq!(frame.header.target, Some("plugin-b".to_string()));
}
