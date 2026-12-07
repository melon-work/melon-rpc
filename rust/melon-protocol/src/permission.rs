//! 平台级权限领域类型（未公开的设计文档）
//!
//! 定义在最底层 crate：内部插件经 melon-plugin-api 的 `PermissionHandle` 窄接口
//! 操作权限表时需要这些类型，而内部插件禁止依赖 melon-router（CLAUDE.md 依赖方向约束）。

/// 权限决策值
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    Allow,
    Deny,
}

/// 表项来源（§4 provenance 一等字段）
///
/// 决策层不读；生命周期清理（§5.6）按它过滤——各来源线只清自己的条目。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provenance {
    /// 客户端 scope 物化（§4.2：连接注册时写入，断开即清）
    Scope,
    /// 插件 manifest requires 物化（§4.3：加载时写入，卸载即清）
    Requires,
    /// 显式授权（§4.4：permission/grant|deny，优先压过物化，不随生命周期清理）
    Explicit,
}

/// 表项快照（§5.5 permission/list 的枚举单位）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionEntryInfo {
    pub caller: String,
    pub target: String,
    pub permission: Permission,
    pub provenance: Provenance,
}
