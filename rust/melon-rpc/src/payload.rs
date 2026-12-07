//! 两段独立载荷（规范 §1.4）：body 与可选的帧尾 binary。

use bytes::Bytes;
use serde_json::Value;

/// body 是主载荷的原始字节，binary 是 `Binary-Length` 所指的裸数据。
/// 二者永不拼接；binary 不参与 JSON 解析。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Payload {
    pub body: Bytes,
    pub binary: Option<Bytes>,
}

impl Payload {
    pub fn new(body: impl Into<Bytes>, binary: Option<Bytes>) -> Self {
        Self {
            body: body.into(),
            binary,
        }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    /// 以 JSON 值为 body，没有 binary。
    pub fn json(value: &Value) -> Self {
        Self {
            body: Bytes::from(serde_json::to_vec(value).unwrap_or_default()),
            binary: None,
        }
    }
}

impl From<Vec<u8>> for Payload {
    fn from(body: Vec<u8>) -> Self {
        Self::new(body, None)
    }
}
