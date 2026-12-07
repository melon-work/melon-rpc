//! JSON-RPC 便利层的严格解析与确定性序列化。
//!
//! Router 与原始帧接口不校验 body（规范 §1.4）；这里的规则只约束 JSON-RPC 便利层。
//! 序列化的键序、紧凑编码与非 ASCII 原样输出是两端实现共同遵守的确定性约束。

use serde::Serialize;
use serde_json::Value;

use crate::error::RpcError;

/// 取消终态的错误码（规范 D3）。
pub const CANCELLED_CODE: i64 = -32800;
/// SDK 发起 cancel 帧的缺省 body（规范 CA-1），两端逐字节一致。
pub const CANCEL_BODY: &str = r#"{"jsonrpc":"2.0","method":"$/cancel","params":{}}"#;
/// 响应侧便利层生成的协议错误（规范 RE-10）。
pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;

// ── 序列化：字段顺序即声明顺序 ──

#[derive(Serialize)]
struct RequestBody<'a> {
    jsonrpc: &'a str,
    id: &'a str,
    method: &'a str,
    /// params 为 null 时不写该键
    #[serde(skip_serializing_if = "Value::is_null")]
    params: &'a Value,
}

/// 请求 body：`{"jsonrpc":"2.0","id":…,"method":…,"params":…}`。
pub fn serialize_request(id: &str, method: &str, params: &Value) -> Vec<u8> {
    to_vec(&RequestBody {
        jsonrpc: "2.0",
        id,
        method,
        params,
    })
}

#[derive(Serialize)]
struct ResultBody<'a> {
    jsonrpc: &'a str,
    id: &'a Value,
    result: &'a Value,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    jsonrpc: &'a str,
    id: &'a Value,
    error: ErrorObject<'a>,
}

#[derive(Serialize)]
struct ErrorObject<'a> {
    code: i64,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a Value>,
}

#[derive(Serialize)]
struct NotificationBody<'a> {
    jsonrpc: &'a str,
    method: &'a str,
    #[serde(skip_serializing_if = "Value::is_null")]
    params: &'a Value,
}

/// 通知 body：无 id（规范 NO-1）。
pub fn serialize_notification(method: &str, params: &Value) -> Vec<u8> {
    to_vec(&NotificationBody {
        jsonrpc: "2.0",
        method,
        params,
    })
}

/// 成功回复的 body。`id` 原样回带：字符串或数字都保持调用方给的 JSON 值（规范 RE-4）。
pub fn serialize_result(id: &Value, result: &Value) -> Vec<u8> {
    to_vec(&ResultBody {
        jsonrpc: "2.0",
        id,
        result,
    })
}

/// 错误回复的 body。
pub fn serialize_error(id: &Value, code: i64, message: &str, data: Option<&Value>) -> Vec<u8> {
    to_vec(&ErrorBody {
        jsonrpc: "2.0",
        id,
        error: ErrorObject {
            code,
            message,
            data,
        },
    })
}

fn to_vec<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

// ── 终态帧的严格解释（规范 §2.4 的 parse_response_envelope）──

/// 终态帧 body 的解释结果。`id` 允许为 null，但 null 不参与 id 匹配。
pub struct ResponseEnvelope {
    pub id: Value,
    pub result: Option<Value>,
    pub error: Option<RpcError>,
}

/// 校验 `jsonrpc == "2.0"`、`id` 字段存在、`result` / `error` 恰好一个以及 error 对象结构。
pub fn parse_response_envelope(body: &[u8]) -> Option<ResponseEnvelope> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    let id = obj.get("id")?.clone();
    match (obj.get("result"), obj.get("error")) {
        (Some(result), None) => Some(ResponseEnvelope {
            id,
            result: Some(result.clone()),
            error: None,
        }),
        (None, Some(error)) => {
            let error = error.as_object()?;
            let code = error.get("code")?.as_i64()?;
            let message = error.get("message")?.as_str()?.to_string();
            let data = error.get("data").cloned();
            Some(ResponseEnvelope {
                id,
                result: None,
                error: Some(RpcError {
                    code,
                    message,
                    data,
                }),
            })
        }
        _ => None,
    }
}

// ── 入站 body 的分类（规范 RE-10）──

/// 入站 body 的分类结果。
pub enum IncomingMessage {
    /// 不是合法 JSON
    NotJson,
    /// 合法 Request：id 为字符串或数字
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    /// 合法 Notification：有 method、无 id
    Notification { method: String, params: Value },
    /// 有 method 且无 id 的通知形态但不合法：记录后丢弃，不回复
    InvalidNotification,
    /// 其余不合法输入：带 Route-Id 时回 -32600
    InvalidRequest,
}

/// params 缺省或为 null 是 melon 约定的「无参数」形态，按合法处理。
fn params_shape_ok(params: &Value) -> bool {
    params.is_null() || params.is_object() || params.is_array()
}

pub fn parse_incoming(body: &[u8]) -> IncomingMessage {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return IncomingMessage::NotJson;
    };
    let Some(obj) = value.as_object() else {
        return IncomingMessage::InvalidRequest;
    };
    let version_ok = obj.get("jsonrpc").and_then(Value::as_str) == Some("2.0");
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return IncomingMessage::InvalidRequest;
    };
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    let shape_ok = version_ok && params_shape_ok(&params);
    match obj.get("id") {
        None => {
            if shape_ok {
                IncomingMessage::Notification {
                    method: method.to_string(),
                    params,
                }
            } else {
                IncomingMessage::InvalidNotification
            }
        }
        Some(id) => {
            if shape_ok && (id.is_string() || id.is_number()) {
                IncomingMessage::Request {
                    id: id.clone(),
                    method: method.to_string(),
                    params,
                }
            } else {
                IncomingMessage::InvalidRequest
            }
        }
    }
}
