use serde_json::{json, Value};

use melon_protocol::{Message, ProtocolError};

#[test]
fn test_message_request_auto_uuid() {
    let msg = Message::request("test/method", json!({"key": "value"}));
    match msg {
        Message::Request(req) => {
            assert_eq!(req.method, "test/method");
            assert_eq!(req.params, json!({"key": "value"}));
            assert_eq!(req.jsonrpc, "2.0");
            // id should be a string UUID
            assert!(req.id.is_string());
        }
        _ => panic!("Expected Request variant"),
    }
}

#[test]
fn test_message_request_with_id() {
    let id = json!("custom-id-123");
    let msg = Message::request_with_id("test/method", json!({"key": "value"}), id.clone());
    match msg {
        Message::Request(req) => {
            assert_eq!(req.id, id);
            assert_eq!(req.method, "test/method");
        }
        _ => panic!("Expected Request variant"),
    }
}

#[test]
fn test_message_response_ok() {
    let id = json!(42);
    let msg = Message::response_ok(id.clone(), json!({"result": "ok"}));
    match msg {
        Message::Response(resp) => {
            assert_eq!(resp.id, id);
            assert_eq!(resp.result, Some(json!({"result": "ok"})));
            assert_eq!(resp.error, None);
            assert_eq!(resp.jsonrpc, "2.0");
        }
        _ => panic!("Expected Response variant"),
    }
}

#[test]
fn test_message_response_err() {
    let id = json!(42);
    let msg = Message::response_err(id.clone(), -32602, "Invalid params");
    match msg {
        Message::Response(resp) => {
            assert_eq!(resp.id, id);
            assert_eq!(resp.result, None);
            let err = resp.error.unwrap();
            assert_eq!(err.code, -32602);
            assert_eq!(err.message, "Invalid params");
            assert_eq!(err.data, None);
        }
        _ => panic!("Expected Response variant"),
    }
}

#[test]
fn test_message_response_err_with_data() {
    let id = json!(42);
    let msg = Message::response_err_with_data(
        id.clone(),
        -32602,
        "Invalid params",
        json!({"field": "scope"}),
    );
    match msg {
        Message::Response(resp) => {
            assert_eq!(resp.id, id);
            let err = resp.error.unwrap();
            assert_eq!(err.code, -32602);
            assert_eq!(err.message, "Invalid params");
            assert_eq!(err.data, Some(json!({"field": "scope"})));
        }
        _ => panic!("Expected Response variant"),
    }
}

#[test]
fn test_message_notification() {
    let msg = Message::notification("file/didChange", json!({"uri": "file:///path"}));
    match msg {
        Message::Notification(notif) => {
            assert_eq!(notif.method, "file/didChange");
            assert_eq!(notif.params, json!({"uri": "file:///path"}));
            assert_eq!(notif.jsonrpc, "2.0");
        }
        _ => panic!("Expected Notification variant"),
    }
}

#[test]
fn test_message_to_bytes_and_from_bytes_request() {
    let msg = Message::request_with_id(
        "config/get",
        json!({"scope": "shared"}),
        json!("req-id"),
    );
    let bytes = msg.to_bytes();
    let decoded = Message::from_bytes(&bytes).unwrap();
    assert_eq!(msg, decoded);
}

#[test]
fn test_message_to_bytes_and_from_bytes_response() {
    let msg = Message::response_ok(json!(1), json!({"value": "..."}));
    let bytes = msg.to_bytes();
    let decoded = Message::from_bytes(&bytes).unwrap();
    assert_eq!(msg, decoded);
}

#[test]
fn test_message_to_bytes_and_from_bytes_notification() {
    let msg = Message::notification("file/didChange", json!({"uri": "file:///path"}));
    let bytes = msg.to_bytes();
    let decoded = Message::from_bytes(&bytes).unwrap();
    assert_eq!(msg, decoded);
}

#[test]
fn test_message_from_bytes_invalid() {
    let result = Message::from_bytes(b"not json");
    assert!(result.is_err());
    match result {
        Err(ProtocolError::Parse(_)) => {}
        _ => panic!("Expected Parse error"),
    }
}

#[test]
fn test_extract_id_request() {
    let body = br#"{"jsonrpc":"2.0","id":"req-123","method":"test","params":{}}"#;
    let id = Message::extract_id(body);
    assert_eq!(id, Some(Value::String("req-123".to_string())));
}

#[test]
fn test_extract_id_response() {
    let body = br#"{"jsonrpc":"2.0","id":42,"result":{"ok":true}}"#;
    let id = Message::extract_id(body);
    assert_eq!(id, Some(Value::Number(42.into())));
}

#[test]
fn test_extract_id_notification() {
    let body = br#"{"jsonrpc":"2.0","method":"notify","params":{}}"#;
    let id = Message::extract_id(body);
    assert_eq!(id, None);
}

#[test]
fn test_extract_id_invalid_json() {
    let body = b"not json";
    let id = Message::extract_id(body);
    assert_eq!(id, None);
}

#[test]
fn test_extract_id_numeric_id() {
    let body = br#"{"jsonrpc":"2.0","id":999,"method":"test"}"#;
    let id = Message::extract_id(body);
    assert_eq!(id, Some(json!(999)));
}

#[test]
fn test_message_with_string_method() {
    let s = String::from("my/method");
    let msg = Message::request(s, json!({}));
    match msg {
        Message::Request(req) => {
            assert_eq!(req.method, "my/method");
        }
        _ => panic!("Expected Request variant"),
    }
}

#[test]
fn test_message_response_err_with_string_message() {
    let s = String::from("error msg");
    let msg = Message::response_err(json!(1), -1, s);
    match msg {
        Message::Response(resp) => {
            assert_eq!(resp.error.unwrap().message, "error msg");
        }
        _ => panic!("Expected Response variant"),
    }
}
