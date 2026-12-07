use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::ProtocolError;

/// JSON-RPC 2.0 消息
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Message {
    Request(Request),
    Response(Response),
    Notification(Notification),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    /// JSON-RPC params 可选：缺省解析为 Null。
    /// 注意 Message 为 untagged 枚举（Request 优先），params 若为必填，
    /// 无参请求（如 entity/list）会落入 Response 变体被误判（8c 实证）。
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Response {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Notification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl Message {
    /// 创建请求（自动生成 UUID 作为 id）
    pub fn request(method: impl Into<String>, params: Value) -> Self {
        let id = Value::String(Uuid::new_v4().to_string());
        Self::request_with_id(method, params, id)
    }

    /// 创建请求（指定 id，用于 pending_calls 匹配）
    pub fn request_with_id(method: impl Into<String>, params: Value, id: Value) -> Self {
        Message::Request(Request {
            jsonrpc: "2.0".to_string(),
            id,
            method: method.into(),
            params,
        })
    }

    /// 创建成功响应
    pub fn response_ok(id: Value, result: Value) -> Self {
        Message::Response(Response {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        })
    }

    /// 创建错误响应
    pub fn response_err(id: Value, code: i64, message: impl Into<String>) -> Self {
        Message::Response(Response {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        })
    }

    /// 创建错误响应（带附加数据）
    pub fn response_err_with_data(
        id: Value,
        code: i64,
        message: impl Into<String>,
        data: Value,
    ) -> Self {
        Message::Response(Response {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: Some(data),
            }),
        })
    }

    /// 创建通知（无 id，不需要响应）
    pub fn notification(method: impl Into<String>, params: Value) -> Self {
        Message::Notification(Notification {
            jsonrpc: "2.0".to_string(),
            method: method.into(),
            params,
        })
    }

    /// 序列化为 UTF-8 JSON 字节
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }

    /// 从字节反序列化
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ProtocolError> {
        serde_json::from_slice(bytes)
            .map_err(|e| ProtocolError::Parse(format!("JSON parse error: {}", e)))
    }

    /// 轻量提取 JSON-RPC id 字段（不完整反序列化）
    ///
    /// 返回值：
    ///   Some(id) — 请求或响应帧，包含 id，应构造带 id 的错误响应
    ///   None     — 通知帧（无 id），不应发送错误响应，静默丢弃
    pub fn extract_id(body: &[u8]) -> Option<Value> {
        let value: Value = serde_json::from_slice(body).ok()?;
        value.get("id").cloned()
    }
}

#[cfg(test)]
mod params_optional_tests {
    use super::*;

    #[test]
    fn request_without_params_parses_as_request() {
        let m = Message::from_bytes(br#"{"jsonrpc":"2.0","id":2,"method":"entity/list"}"#).unwrap();
        assert!(matches!(m, Message::Request(_)));
    }

    #[test]
    fn notification_without_params_parses_as_notification() {
        let m = Message::from_bytes(br#"{"jsonrpc":"2.0","method":"x/y"}"#).unwrap();
        assert!(matches!(m, Message::Notification(_)));
    }

    #[test]
    fn response_still_parses_as_response() {
        let m = Message::from_bytes(br#"{"jsonrpc":"2.0","id":2,"result":[]}"#).unwrap();
        assert!(matches!(m, Message::Response(_)));
    }
}
