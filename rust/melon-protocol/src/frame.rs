#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub header: FrameHeader,
    /// JSON-RPC 消息体，恒为纯 JSON（Frame 表示不变式，未公开的设计文档 §4.5：
    /// 裸数据绝不拼入 body，否则所有 Message::from_bytes 解析点
    /// trailing-characters 整帧丢弃、路由错误回包 id 为 null）
    pub body: Vec<u8>,
    /// 帧尾裸数据载荷（未公开的设计文档 §4：`Binary-Length` 头所指，可选）。
    /// 任意字节、不要求 UTF-8；与 body 同帧独立存在、同帧路由。
    pub binary: Option<bytes::Bytes>,
}

/// 帧模式（未公开的设计文档 §1）：只控制路由生命周期，与载荷正交。
///
/// 缺省（None）语义按方向分：请求 = 普通调用（注册路由等一帧回复）；
/// 响应 = final（回投并消费条目）——普通回复天然即 final，老插件零改动。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameMode {
    /// 请求方向：通知，不注册路由表，投递即完成
    Notify,
    /// 请求方向：取消意图，按 Route-Id 查表转发，不注册、不消费条目
    Cancel,
    /// 响应方向：活性心跳，只续期不回投（body/binary 不投递）
    Heartbeat,
    /// 响应方向：过程帧，续期并原样回投，不消费条目
    Progress,
    /// 响应方向：终态帧，原样回投并恰好一次消费条目
    Final,
}

impl FrameMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            FrameMode::Notify => "notify",
            FrameMode::Cancel => "cancel",
            FrameMode::Heartbeat => "heartbeat",
            FrameMode::Progress => "progress",
            FrameMode::Final => "final",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "notify" => Some(FrameMode::Notify),
            "cancel" => Some(FrameMode::Cancel),
            "heartbeat" => Some(FrameMode::Heartbeat),
            "progress" => Some(FrameMode::Progress),
            "final" => Some(FrameMode::Final),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FrameHeader {
    pub content_length: u64,
    pub target: Option<String>,
    pub source: Option<String>,
    pub route_id: Option<String>,
    pub mode: Option<FrameMode>,
    /// 未识别头部原样保留（未公开的设计文档 §1.1：不识别语义 ≠ 丢弃，重编码时写回）。
    /// 结构性头（Content-Length/Binary-Length）与类型化头（Target/Source/Route-Id/Mode）
    /// 不进此表；其余头的 (name, value) 按出现顺序保留，允许重复。
    pub extensions: Vec<(String, String)>,
}

impl Frame {
    /// 模式 1: 插件/客户端发送请求或通知
    ///
    /// 设置 Target，不设 Source（由 Transport recv_loop 注入）
    /// 和 Route-Id（由 Router 生成）。
    pub fn with_target(target: impl Into<String>, body: Vec<u8>) -> Self {
        let content_length = body.len() as u64;
        Self {
            header: FrameHeader {
                content_length,
                target: Some(target.into()),
                source: None,
                route_id: None,
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        }
    }

    /// 模式 2: 插件/客户端返回响应
    ///
    /// 设置 Route-Id（来自收到的请求帧），不设 Source 和 Target。
    pub fn with_route_id(route_id: impl Into<String>, body: Vec<u8>) -> Self {
        let content_length = body.len() as u64;
        Self {
            header: FrameHeader {
                content_length,
                target: None,
                source: None,
                route_id: Some(route_id.into()),
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        }
    }

    /// 模式 3: Host 发起请求
    ///
    /// 设置 Source 和 Target。Host 不经过 Transport，直接写入 Router channel，
    /// 因此必须自行设置 Source。
    pub fn with_source_and_target(
        source: impl Into<String>,
        target: impl Into<String>,
        body: Vec<u8>,
    ) -> Self {
        let content_length = body.len() as u64;
        Self {
            header: FrameHeader {
                content_length,
                target: Some(target.into()),
                source: Some(source.into()),
                route_id: None,
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        }
    }

    /// 模式 4: Host 返回响应
    ///
    /// 设置 Source 和 Route-Id。
    pub fn with_source_and_route_id(
        source: impl Into<String>,
        route_id: impl Into<String>,
        body: Vec<u8>,
    ) -> Self {
        let content_length = body.len() as u64;
        Self {
            header: FrameHeader {
                content_length,
                target: None,
                source: Some(source.into()),
                route_id: Some(route_id.into()),
                mode: None,
                extensions: Vec::new(),
            },
            body,
            binary: None,
        }
    }

    /// 设置帧模式（builder 风格，未公开的设计文档 §1）
    pub fn with_mode(mut self, mode: FrameMode) -> Self {
        self.header.mode = Some(mode);
        self
    }

    /// 附加帧尾裸数据载荷（builder 风格，未公开的设计文档 §4）：
    /// `Frame::with_target(.., body).with_binary(bin)`。
    /// 空载荷归一化为无 `Binary-Length` 头（与 decode 侧 None 对齐）。
    pub fn with_binary(mut self, binary: bytes::Bytes) -> Self {
        if binary.is_empty() {
            return self;
        }
        self.binary = Some(binary);
        self
    }
}
