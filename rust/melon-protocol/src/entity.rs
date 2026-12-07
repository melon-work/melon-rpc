use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

fn string_or_vec<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    let v = Value::deserialize(d)?;
    Ok(match v {
        Value::String(s) => vec![s],
        Value::Array(a) => a.into_iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => vec![],
    })
}

/// 实体类型：设计定义的封闭枚举，服务端盖章/校验，非自我声明。
/// 阶段 8c 统一 type 词汇表（未公开的设计文档 §3.1）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EntityType {
    Host,
    Internal,
    #[serde(rename = "plugin-stdio")]
    PluginStdio,
    #[serde(rename = "plugin-tcp")]
    PluginTcp,
    /// 静态插件：无进程，仅声明 + 贡献目录（内容型插件，未公开的设计文档）
    #[serde(rename = "plugin-static")]
    PluginStatic,
    #[serde(rename = "client-stdio")]
    ClientStdio,
    #[serde(rename = "client-tcp")]
    ClientTcp,
    #[serde(rename = "client-ws")]
    ClientWs,
}

impl EntityType {
    /// 是否外部插件（可 start/stop/restart/unload/scan）
    pub fn is_external_plugin(&self) -> bool {
        matches!(self, Self::PluginStdio | Self::PluginTcp | Self::PluginStatic)
    }

    /// 是否客户端
    pub fn is_client(&self) -> bool {
        matches!(self, Self::ClientStdio | Self::ClientTcp | Self::ClientWs)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MethodDecl {
    pub method: String,
    #[serde(default)] pub description: String,
    #[serde(default)] pub schema: Option<Value>,
    #[serde(default)] pub target: Option<String>,
    /// 方法可节点化 opt-in（未公开的设计文档 D7：默认 false——tool 词条聚合与静态校验只认
    /// opt-in，防爆面而非权限；管理面方法进不了流程词汇表）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodeable: Option<bool>,
}

/// 通知方向以声明插件为视角：inbound = 插件接收，outbound = 插件发布。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NotificationDirection {
    Inbound,
    Outbound,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotificationDecl {
    pub method: String,
    pub direction: NotificationDirection,
    #[serde(default)] pub description: String,
    #[serde(default)] pub schema: Option<Value>,
}

/// 实体向外暴露的全部访问接口目录。Request 与 Notification 并列，
/// 后续新增接口类型也在本对象内扩展，不再使用顶层数组。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProvidesDecl {
    #[serde(default)] pub requests: Vec<MethodDecl>,
    #[serde(default)] pub notifications: Vec<NotificationDecl>,
}

/// 运行时依赖/授权声明（未公开的设计文档 §4.3，target 主键）。
/// 授权消费粒度是 (caller, target)——`target` 即授权单元（grant(plugin_id, target)），
/// 最小合法声明 {target} 恰好就是一个 grant；methods 降为可选审计/文档字段（无强制力）。
/// requires 与 provides 异构：provides 是接口目录（method 天然主键），
/// requires 是依赖/授权声明（target 天然主键）。
///
/// target 为 serde 必填（缺 target 的条目直接拒绝，无兼容保留——仓库 manifest 已
/// 全部迁移）；target 的合法性（前缀/字符集）不靠 serde 承担，
/// 在解析处显式校验：外部插件 manifest 由 external_scanner 校验、内部插件 manifest
/// 由 InternalManifest::validate 校验，两处共用下方 is_valid_requires_target。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RequiresDecl {
    /// 授权单元（目标端点 ID，如 "#core-config"）
    pub target: String,
    /// 该 target 下实际调用的方法（审计/文档，无强制力）
    #[serde(default)] pub methods: Vec<String>,
    /// 该依赖的用途说明
    #[serde(default)] pub description: String,
}

/// requires target 合法性校验（§4.3/§4.5）：静态端点 ID（`#` 前缀 + [a-z0-9-]+）
/// 或模式伪 target（下方 `~` 语法）。
///
/// **精确客户端 target（`#client-stdio` / `#key-xxx` 等）可静态声明**
///（2026-11-12 裁决：删除原 CLIENT_PREFIXES 禁令——"动态身份不适合写死"只能
/// 说明类别化场景不合适，推不出禁止静态形态；固定客户端端点是部署时可知的
/// 拓扑，精确声明反而更最小权限。动态类别场景仍用模式伪 target）。
/// 注意 WS 用户名（无 `#` 前缀）不可能作为静态 target——静态 target 必须
/// `#` 开头或 `~` 模式，username 建号即无 `#`，按构造不相交。
/// 管理域 target（#host / #core-auth）可声明（声明自由，§4.3 配套 admin 审计 +
/// 事后禁止）。另一独立限制不受本函数影响：插件**自身注册**的 entity id 不得
/// 占用 `#client-*` / `#key-*` 保留前缀（见各注册处 id 校验，路由命名空间
/// 正确性）。内部/外部 manifest 两个解析处共用本函数，保证同一判定口径。
pub fn is_valid_requires_target(target: &str) -> bool {
    // 模式伪 target（2026-09-12 修订）：廉价形状校验（必要条件）——标记 + '^'
    // 锚定 + 非空模式体。权威的正则编译校验收口在 Router 写路径（编译只在
    // melon-router，本 crate 不为此引入 regex 依赖）；形状过、编译挂的窄缝由
    // 启动物化 error 日志与 grant/deny 的 Result 错误双面照亮。
    if let Some(pat) = target.strip_prefix('~') {
        return pat.starts_with('^') && pat.len() > 1;
    }
    let name = match target.strip_prefix('#') {
        Some(n) => n,
        None => return false,
    };
    // 2026-11-12 裁决：删除客户端保留前缀（key-/client-）拒绝分支——精确
    // 客户端 target 合法；下方字符集校验（[a-z0-9-]+）天然放行 client-stdio /
    // key-xxx 等值。动态类别场景走上方 '~' 模式伪 target。
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// target 是否为模式伪 target（'~' 标记 + 正则体，如 `~^[^#]` 匹配全体 WS 用户）。
///
/// 首字符三分语法（命名空间按构造不相交）：`#` = 实体 ID / `~` = 系统语法
///（模式伪 target）/ 字母数字 = WS 用户名（建号处强制）。决策时 Router 对
/// target 现场求"是否命中模式"，表里存的是静态模式串——不违反"Router 只查表"。
pub fn is_pattern_target(target: &str) -> bool {
    target.starts_with('~')
}

/// routing id / 帧 source 是否为**客户端实体**（人机调用方，非插件/host）：
/// 无 `#` 前缀 = WS/TCP 登录用户名；`#client-*` / `#key-*` = 客户端保留前缀
///（stdio 桌面客户端注册为 `#client-stdio`，未授权 TCP/WS 连接占位 `#key-*`）。
///
/// 「`#` 前缀 = 插件」的三分法只对**服务侧**实体成立；客户端实体存在带 `#`
/// 的保留命名空间（`#client-*` / `#key-*`）。判定调用方身份（人 vs agent）的
/// 各处（principal 盖章 / rootPath 反查决策）必须经本函数，否则桌面 stdio
/// 客户端会被误判为插件。
pub fn is_client_entity(source: &str) -> bool {
    match source.strip_prefix('#') {
        Some(name) => name.starts_with("client-") || name.starts_with("key-"),
        None => !source.is_empty(),
    }
}

/// 声明侧：任何实体的完整自我声明（8a 四件套 → 8c 八字段收敛）。
/// 外部/内部 manifest、client/authorize、host 自声明四处共用。
/// 注意：id/type/state/base_dir 是服务端权威字段，不属于本结构——
/// 类型级分离使「客户端自报 type/state 伪造身份」在编译期不可表达。
///
/// 全字段 serde(default)：authorize 场景容忍缺省；manifest 场景的必填约束
/// 不靠 serde 承担，而在解析处显式校验（InternalManifest::validate /
/// 外部 PluginManifest 解析处校验 name/version 非空）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EntityDeclaration {
    #[serde(default)] pub name: String,
    #[serde(default)] pub version: String,
    #[serde(default)] pub description: String,
    #[serde(default, deserialize_with = "string_or_vec")] pub category: Vec<String>,
    #[serde(default)] pub attributes: Map<String, Value>,
    #[serde(default)] pub provides: ProvidesDecl,
    #[serde(default)] pub requires: Vec<RequiresDecl>,
    /// 插件贡献点统一入口：前端每个 config JSON = 一个贡献点，插件按需贡献。
    /// （v2 起取代旧 views 声明——未公开的设计文档）
    #[serde(default)] pub ui: UiContributions,
    /// 贡献点根目录声明（未公开的设计文档 §3.1）：可选、
    /// 相对插件目录的路径；宿主据此经 #core-info info/contributions 供给
    /// contributes/<extensionPoint>/ 静态资产（外部磁盘装载 / 内部编译期内嵌，
    /// 双装载器同一输出）。合法性（相对路径 + 无 `..` 逃逸）在解析处显式校验
    ///（两处共用 is_valid_contribution_dir）；目录不存在仅 warn 不拒启动。
    /// 取代已退役的 14F manifest 内联通道（flowNodeTypes）——域贡献一律进
    /// 贡献目录，manifest 只声明根。
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "contributionDir")]
    pub contribution_dir: Option<String>,
    /// 自有扩展点声明（M4 复评拍板 #4——扩展点发现声明制）：本实体是哪些
    /// 扩展点的 owner（装载/校验/开关面的责任方）。声明挂谁的 manifest 谁即
    /// owner（载体自证，框架登记转发不裁决）；同名声明先注册者胜（owner 唯一，
    /// 防开关路由歧义）。owner≠唯一贡献者（不限制贡献面）。形状校验宽松：
    /// 非 [a-z0-9-]+ 的名字在枚举面被滤除（contributions 查询侧本就拒非法名）
    #[serde(default, skip_serializing_if = "Vec::is_empty", rename = "contributionPoints")]
    pub contribution_points: Vec<String>,
}

impl EntityDeclaration {
    /// authorize 缺省声明：category=["user"]，其余为空
    pub fn user() -> Self {
        Self { category: vec!["user".into()], ..Default::default() }
    }
}

/// 输出侧：entity/list 专用聚合快照 = 声明 ⊕ 服务端权威字段。
/// 仅用于输出，不作为任何声明场景的解析目标。
#[derive(Debug, Clone, Serialize)]
pub struct EntityInfo {
    pub id: String,
    #[serde(rename = "type")]
    pub entity_type: EntityType,
    /// 插件=PluginState Debug 串；client/host 恒 "Running"
    pub state: String,
    #[serde(flatten)]
    pub decl: EntityDeclaration,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub config: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

// ── 贡献点统一供给（未公开的设计文档）──
// 框架只拥有"贡献根目录"一个概念：manifest 声明 contributionDir，宿主经
// #core-info info/contributions 按 extensionPoint 子目录名供出条目；子目录
// 语义/条目 schema/校验/冲突策略归域 owner 插件（统一发现不统一策略）。

/// info/contributions 单条目：id = 条目文件名主干（单文件条目）或条目子目录名
///（树形条目）；content = 单文件条目的文件原文（树形条目为空串，文件集在 files）。
/// v1 仅 .json 单文件；v1.1 format 扩展（skills/ 扩展点立项）新增树形条目——
/// 消费端以 `files` 非空判定树形形态；单文件条目不含 files（wire 缺省）。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ContributionEntry {
    pub id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<ContributionFile>,
}

/// 树形条目内单文件：path = 条目子目录内相对路径（`/` 分隔，如 "SKILL.md"），
/// content = 文件原文（UTF-8；宿主装载侧非 UTF-8 整条目跳过，不静默部分装载）。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ContributionFile {
    pub path: String,
    pub content: String,
}

/// 框架根源开关禁用清单条目（info/contributionSwitches）：被关条目的
/// 三元组投影——供给层已滤除（info/contributions 看不到它们），面板凭此
/// 清单展示关闭态并提供"恢复"操作（M4 复评拍板 #4 配套读面）
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ContributionSwitch {
    pub contributor: String,
    pub extension_point: String,
    pub id: String,
}

/// 扩展点发现枚举面条目（info/extensionPoints）：(扩展点名, owner 实体)——
/// owner 身份来自 manifest 的 EntityDeclaration.contribution_points 声明
///（M4 复评拍板 #4；统一面板据此自动发现扩展点并路由开关调用）
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionPointOwner {
    pub extension_point: String,
    pub owner: String,
}

/// info/contributions 单贡献者输出：contributor = 实体 ID；state 随行透传
///（声明≠存活——贡献者不在 Running 态如何处置，策略归域 owner）。entries
/// 为空的贡献者不出现在供给输出中。
#[derive(Debug, Clone, Serialize)]
pub struct EntityContributions {
    pub contributor: String,
    pub state: String,
    pub entries: Vec<ContributionEntry>,
}

/// 内部插件编译期内嵌贡献（include_dir!/include_str! 装载后随注册交给宿主）：
/// extensionPoint → 条目集。BTreeMap 保证供给顺序确定。
pub type EmbeddedContributions = std::collections::BTreeMap<String, Vec<ContributionEntry>>;

/// contributionDir 合法性校验（两解析处共用，照 is_valid_requires_target 模式）：
/// 非空相对路径，规范化后 confine 在插件 base_dir 内——拒绝绝对路径（POSIX /
/// Windows 盘符 / UNC）与 `..` 逃逸段（第三方插件部分不可信）。
pub fn is_valid_contribution_dir(dir: &str) -> bool {
    let dir = dir.trim();
    if dir.is_empty() {
        return false;
    }
    let normalized = dir.replace('\\', "/");
    if normalized.starts_with('/') {
        return false; // POSIX 绝对路径（含 UNC 的 // 前缀形态）
    }
    !normalized.split('/').any(|seg| {
        seg == ".."           // 逃逸段
            || seg.contains(':') // Windows 盘符（C:）与备用流（X:）
    })
}

/// extensionPoint 合法性校验（info/contributions 参数）：非空单段短名
///（[a-z0-9-]+）——宿主只按子目录名供给，不接受路径语义。
pub fn is_valid_extension_point(ep: &str) -> bool {
    !ep.is_empty()
        && ep
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

// ── 插件贡献点 v2（未公开的设计文档）──
// 统一范式：前端每个 config JSON = 一个贡献点，插件 manifest 经 `ui` 节点按需贡献。
// 条目合并语义（追加而非覆盖）；命名空间由前端拼 ${pluginId}/${localId}；
// 生命周期随 plugin/stateChanged 对称进退（Running 应用 / Stopped 置灰 / Unloaded 注销）。

/// ui 节点：各贡献点的并集，全字段可选（插件按实际需求贡献其中某几个）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiContributions {
    #[serde(default)] pub views: Vec<UiViewDecl>,
    #[serde(default)] pub commands: Vec<CommandDecl>,
    #[serde(default)] pub intent_routing: Vec<IntentRouteDecl>,
    #[serde(default)] pub left_icon_bar: IconBarContrib,
    #[serde(default)] pub right_icon_bar: IconBarContrib,
    #[serde(default)] pub status_bar: StatusBarContrib,
    #[serde(default)] pub title_bar: TitleBarContrib,
    /// → context-menus.json 贡献。key = menu location id（editor/tab/context、
    /// view/<viewId>/item/context 等，前端 未公开的设计文档 D2 清单）；未知 key 前端 warn 跳过。
    /// schema-only 增量（#[serde(default)]，老 manifest 兼容）。
    #[serde(default)] pub context_menus: std::collections::HashMap<String, Vec<ContextMenuItemDecl>>,
    /// → 设置面板贡献（ui.settings）：声明式设置域，前端注册进 settingsRegistry。
    /// schema-only 增量（#[serde(default)]，老 manifest 兼容）。
    #[serde(default)] pub settings: Vec<SettingsDomainDecl>,
    /// → melon-http 动态反代（ui.httpRoutes，§2.9/P7）：插件进程内嵌 loopback
    /// HTTP listener 的路由白名单，挂载于 `/plugins/{id}/api/*` 子树。唯一不经
    /// 前端 ContributionApplier 的 ui 贡献点（消费者 = melon-http 属框架自身）。
    /// 协议层透传；path 形状/方法白名单/去重由消费端校验，非法条目 warn + 跳过。
    /// schema-only 增量（#[serde(default)]，老 manifest 兼容，不声明 = 零路由）。
    #[serde(default)] pub http_routes: Vec<UiHttpRouteDecl>,
}

/// → ui.httpRoutes 贡献项：声明"哪些路径/方法可经 melon-http 反代暴露"。
/// 首个消费者：mobile-register 注册端点（未公开的设计文档 §5）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiHttpRouteDecl {
    /// 路由路径，须以 '/' 开头（如 "/register/challenge"），消费端校验形状
    pub path: String,
    /// 允许方法（v1 白名单 {GET, POST}，消费端校验）
    pub methods: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// → ui.settings 贡献项：插件声明一个配置域（字段面与前端 SettingsRegistration 一致）。
/// id 为本地短 id，前端拼 `${pluginId}/${id}` 命名空间后同时用作落盘 section 名；
/// schema 结构由前端 SettingFieldSchema 定义，协议层透传不校验（注册前由前端运行时校验）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettingsDomainDecl {
    pub id: String,
    pub label: String,
    #[serde(default)] pub category: Option<String>,
    #[serde(default)] pub icon: Option<String>,
    #[serde(default)] pub order: Option<i32>,
    /// 'workspace' | 'global'（缺省语义归前端归一化层，协议层透传）
    #[serde(default)] pub scope: Option<String>,
    /// 字段 schema 集合（key 即字段名；结构由前端 SettingFieldSchema 定义，协议层透传）
    #[serde(default)] pub schema: std::collections::BTreeMap<String, serde_json::Value>,
    /// page 型域引用的视图全名（同图标栏 view: 引用；未公开的设计文档 §3.2）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    /// 设置树搜索关键词，纯搜索元数据、任意域可用（条数/长度约束归前端；同上文档 §3.1/§3.2）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keywords: Option<Vec<String>>,
}

/// → views.json 贡献。加载方式三选一：component（内建组件引用）/ hosted（后端托管
/// 静态页）/ url（自托管远程页）。三选一的互斥校验不在 serde 层，由前端注册处承担
/// （与 manifest 必填约束不依赖 serde 的既有契约一致）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiViewDecl {
    pub id: String,
    pub title: String,
    #[serde(default)] pub icon: Option<String>,
    #[serde(default)] pub component: Option<String>,
    #[serde(default)] pub hosted: Option<String>,
    #[serde(default)] pub url: Option<String>,
    #[serde(default)] pub singleton: Option<bool>,
    #[serde(default)] pub closable: Option<bool>,
    #[serde(default)] pub default_target: Option<String>,
    #[serde(default)] pub show_header: Option<bool>,
    /// 面板标题头操作按钮（结构由前端 PanelAction 定义，协议层透传）
    #[serde(default)] pub header_actions: Option<Value>,
    /// 弹窗声明 width/height/closeOnOverlay（结构由前端 DialogOptions 定义，协议层透传，
    /// defaultTarget=dialog 时生效；缺省值语义归前端归一化层）
    #[serde(default)] pub dialog: Option<Value>,
    /// 面板首选尺寸 width/height（px，结构由前端 PanelSizeOptions 定义，协议层透传，
    /// defaultTarget=left/right 时取 width、bottom 时取 height；仅作打开/切换初始值）
    #[serde(default)] pub panel_size: Option<Value>,
    /// 面板内标题可编辑（与 views.json editable 同语义）
    #[serde(default)] pub editable: Option<bool>,
    /// 视图右键菜单三态 framework/custom/none（与 views.json contextMenu 同语义）
    #[serde(default)] pub context_menu: Option<String>,
}

/// → commands.json 贡献。执行模型：前端注册 handler → 向本插件发 method RPC。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandDecl {
    pub id: String,
    pub title: String,
    #[serde(default)] pub category: Option<String>,
    /// 向本插件发起的 RPC 方法名；纯 openView 本地命令可省（plugin-static
    /// 插件的菜单入口即此形态——无进程无 RPC 面，前端 openView 后即返回）
    #[serde(default)]
    pub method: Option<String>,
    /// 静态参数（动态上下文参数 v1 不支持）
    #[serde(default)] pub params: Option<Value>,
    /// 默认快捷键（进 keybindings 默认层，用户覆盖优先）
    #[serde(default)] pub shortcut: Option<String>,
    /// 执行时先 open 的视图（效果体现在面板上的命令用，如 ai-assistant）
    #[serde(default)] pub open_view: Option<String>,
    /// 执行前确认弹窗（未公开的设计文档 §4.4）：取消则不发 RPC。
    /// 校验纪律同 ui 其他字段——协议层透传，前端运行时校验（message 缺失前端忽略）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm: Option<CommandConfirmDecl>,
    /// 执行前输入弹窗（§4.4）：输入值按 param 键并入 RPC params 顶层；
    /// defaultValue 支持 ${context.xxx} 引用菜单命中上下文；空输入/未变更不发
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<CommandPromptDecl>,
}

/// 命令确认弹窗声明（CommandDecl.confirm）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandConfirmDecl {
    #[serde(default)] pub message: String,
    #[serde(default)] pub hint: String,
    #[serde(default)] pub confirm_text: String,
}

/// 命令输入弹窗声明（CommandDecl.prompt）；param 为输入值并入 params 的键名
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandPromptDecl {
    #[serde(default)] pub message: String,
    #[serde(default)] pub hint: String,
    /// 支持 ${context.xxx}（前端解析；协议层只透传模板串）
    #[serde(default)] pub default_value: String,
    #[serde(default)] pub param: String,
    #[serde(default)] pub confirm_text: String,
}

/// → intent-routing.json 贡献（按 intent 追加扩展名路由；冲突内建优先）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntentRouteDecl {
    pub intent: String,
    #[serde(default)] pub routes: std::collections::HashMap<String, String>,
}

/// → 左/右图标栏贡献（top/bottom 分组，条目纯引用 viewId/cmd，无加载说明）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IconBarContrib {
    #[serde(default)] pub top: Vec<IconBarItemDecl>,
    #[serde(default)] pub bottom: Vec<IconBarItemDecl>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IconBarItemDecl {
    pub icon: String,
    pub title: String,
    /// view:xxx / cmd:xxx 协议（与宿主条目一致）
    pub action: String,
    /// 稳定条目 id：用户级偏好键锚点（每侧显隐/组覆盖）；缺省时前端回退 action 串
    #[serde(default)] pub id: Option<String>,
    #[serde(default)] pub order: Option<i32>,
}

/// → status-bar.json 贡献（left/right 区域，条目引用 viewId）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StatusBarContrib {
    #[serde(default)] pub left: Vec<StatusBarItemDecl>,
    #[serde(default)] pub right: Vec<StatusBarItemDecl>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusBarItemDecl {
    pub id: String,
    pub view_id: String,
    #[serde(default)] pub order: Option<i32>,
}

/// → title-bar.json 贡献（menus / areas / toolbar 三子结构 + 专属一级菜单申请）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TitleBarContrib {
    /// key = 宿主菜单 id（file/edit/view/run/tools/help）或保留字 "$self"
    #[serde(default)] pub menus: std::collections::HashMap<String, Vec<MenuItemDecl>>,
    #[serde(default)] pub top_level_menu: Option<TopLevelMenuDecl>,
    #[serde(default)] pub areas: AreasContrib,
    #[serde(default)] pub toolbar: Vec<ToolbarItemDecl>,
}

/// 菜单项贡献。command 引用本插件 commands[].id（短 id，前端拼全）。
/// 多层级预留：未来加 submenu 递归字段 + 级联渲染器，贡献声明向后兼容。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MenuItemDecl {
    pub command: String,
    #[serde(default)] pub group: Option<String>,
    #[serde(default)] pub title: Option<String>,
    /// 勾选态 when 表达式（前端 TitleBar 求值渲染 ✓；输入 = 瞬态上下文键 ∪
    /// 配置上下文 ${domain}.${field}，协议层透传不校验）
    #[serde(default)] pub checked: Option<String>,
}

/// → context-menus.json 右键项贡献（phase15）。command 引用本插件 commands[].id
/// （短 id，前端拼全）；when 为 VS Code 子集表达式（前端 utils/when.ts 求值；
/// 语法与键名校验在前端应用期，协议层透传——先例为 UiViewDecl 前端校验）。
/// 与 title-bar 的 MenuItemDecl 平行、不复用——后者有 title 覆盖语义且无
/// when/order，右键项 label 单源于命令定义（未公开的设计文档 D3）。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextMenuItemDecl {
    pub command: String,
    #[serde(default)] pub group: Option<String>,
    /// 对齐 IconBarItemDecl.order / StatusBarItemDecl.order 先例
    #[serde(default)] pub order: Option<i32>,
    #[serde(default)] pub when: Option<String>,
    /// 勾选态 when 表达式（前端打开瞬间求值，true 渲染 ✓；协议层透传不校验）
    #[serde(default)] pub checked: Option<String>,
}

/// 专属一级菜单容器（每插件最多一个）；内容经 menus.$self 贡献，内容驱动显示。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TopLevelMenuDecl {
    pub title: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AreasContrib {
    #[serde(default)] pub left: Vec<AreaItemDecl>,
    #[serde(default)] pub center: Vec<AreaItemDecl>,
    #[serde(default)] pub right: Vec<AreaItemDecl>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AreaItemDecl {
    pub id: String,
    pub view_id: String,
    #[serde(default)] pub order: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolbarItemDecl {
    pub icon: String,
    pub title: String,
    /// cmd:xxx（引用本插件命令，前端拼全）/ view:xxx
    pub action: String,
    #[serde(default)] pub order: Option<i32>,
    #[serde(default)] pub variant: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_type_serde_roundtrip_all_seven() {
        let cases = [
            (EntityType::Host, "\"host\""),
            (EntityType::Internal, "\"internal\""),
            (EntityType::PluginStdio, "\"plugin-stdio\""),
            (EntityType::PluginTcp, "\"plugin-tcp\""),
            (EntityType::ClientStdio, "\"client-stdio\""),
            (EntityType::ClientTcp, "\"client-tcp\""),
            (EntityType::ClientWs, "\"client-ws\""),
        ];
        for (ty, json) in cases {
            assert_eq!(serde_json::to_string(&ty).unwrap(), json);
            let back: EntityType = serde_json::from_str(json).unwrap();
            assert_eq!(back, ty);
        }
    }

    #[test]
    fn entity_type_predicates() {
        assert!(EntityType::PluginStdio.is_external_plugin());
        assert!(EntityType::PluginTcp.is_external_plugin());
        assert!(!EntityType::Internal.is_external_plugin());
        assert!(!EntityType::Host.is_external_plugin());
        assert!(EntityType::ClientWs.is_client());
        assert!(EntityType::ClientTcp.is_client());
        assert!(EntityType::ClientStdio.is_client());
        assert!(!EntityType::Host.is_client());
    }

    #[test]
    fn is_client_entity_classification() {
        // 客户端保留前缀（#client-* / #key-*）与用户名均为客户端
        assert!(is_client_entity("#client-stdio"));
        assert!(is_client_entity("#client-ws"));
        assert!(is_client_entity("#key-abc123"));
        assert!(is_client_entity("alice"));
        // 服务实体前缀（插件/host）与空串不是客户端
        assert!(!is_client_entity("#core-flow"));
        assert!(!is_client_entity("#water-agent"));
        assert!(!is_client_entity("#host"));
        assert!(!is_client_entity(""));
    }

    #[test]
    fn entity_type_rejects_old_tags() {
        // 旧词汇（8c 前）不得再解析
        assert!(serde_json::from_str::<EntityType>("\"stdio\"").is_err());
        assert!(serde_json::from_str::<EntityType>("\"tcp\"").is_err());
    }

    #[test]
    fn declaration_category_accepts_single_string() {
        let e: EntityDeclaration = serde_json::from_str(r#"{"category":"ai"}"#).unwrap();
        assert_eq!(e.category, vec!["ai".to_string()]);
    }

    #[test]
    fn declaration_all_fields_default_empty() {
        let e: EntityDeclaration = serde_json::from_str(r#"{}"#).unwrap();
        assert!(e.name.is_empty() && e.version.is_empty() && e.description.is_empty());
        assert!(e.category.is_empty());
        assert!(e.attributes.is_empty());
        assert!(e.provides.requests.is_empty() && e.provides.notifications.is_empty());
        assert!(e.requires.is_empty());
        assert!(e.ui.views.is_empty() && e.ui.commands.is_empty());
    }

    #[test]
    fn declaration_parses_full_self_description() {
        let e: EntityDeclaration = serde_json::from_str(
            r##"{
                "name": "x", "version": "1.0.0", "description": "d",
                "category": ["core","fs"],
                "attributes": {"k": 1},
                "provides": {
                    "requests": [{"method": "fs/readFile", "description": "读文件"}],
                    "notifications": [{
                        "method": "fs/onChanged", "direction": "outbound",
                        "description": "文件变化", "schema": {"type": "object"}
                    }]
                },
                "requires": [{"target": "#core-config", "methods": ["config/get"]}],
                "ui": {"views": [{"id":"v","title":"V","url":"http://x/"}]}
            }"##,
        )
        .unwrap();
        assert_eq!(e.provides.requests[0].method, "fs/readFile");
        assert_eq!(e.provides.notifications[0].method, "fs/onChanged");
        assert_eq!(e.provides.notifications[0].direction, NotificationDirection::Outbound);
        assert_eq!(e.requires[0].target, "#core-config");
        assert_eq!(e.requires[0].methods, vec!["config/get".to_string()]);
        assert_eq!(e.ui.views.len(), 1);
        assert_eq!(e.ui.views[0].url.as_deref(), Some("http://x/"));
    }

    // ── ui.httpRoutes（§2.9/P7：melon-http 动态反代路由白名单）──

    #[test]
    fn ui_http_routes_parse_and_default_empty() {
        // 缺省 = 零路由（老 manifest 兼容，存量插件行为不变）
        let e: EntityDeclaration = serde_json::from_str(r#"{"ui": {"views": []}}"#).unwrap();
        assert!(e.ui.http_routes.is_empty());
        let e: EntityDeclaration = serde_json::from_str(r#"{}"#).unwrap();
        assert!(e.ui.http_routes.is_empty());

        let e: EntityDeclaration = serde_json::from_str(
            r#"{
                "ui": {
                    "httpRoutes": [
                        {"path": "/register/challenge", "methods": ["GET"], "description": "注册挑战"},
                        {"path": "/register", "methods": ["POST"]}
                    ]
                }
            }"#,
        )
        .unwrap();
        assert_eq!(e.ui.http_routes.len(), 2);
        assert_eq!(e.ui.http_routes[0].path, "/register/challenge");
        assert_eq!(e.ui.http_routes[0].methods, vec!["GET".to_string()]);
        assert_eq!(e.ui.http_routes[0].description.as_deref(), Some("注册挑战"));
        assert_eq!(e.ui.http_routes[1].methods, vec!["POST".to_string()]);
        assert!(e.ui.http_routes[1].description.is_none());

        // wire 序列化 camelCase；description None 不落 wire
        let out = serde_json::to_value(&e.ui).unwrap();
        assert_eq!(out["httpRoutes"][0]["path"], "/register/challenge");
        assert!(out["httpRoutes"][1].get("description").is_none());
    }

    // ── 贡献点声明与供给（未公开的设计文档）──

    #[test]
    fn declaration_contribution_dir_optional_and_omitted_when_absent() {
        // 缺省 = 无贡献（serde(default) + None 不序列化——entity/list 不搬运空字段）
        let e: EntityDeclaration = serde_json::from_str(r#"{}"#).unwrap();
        assert!(e.contribution_dir.is_none());
        let out = serde_json::to_value(&e).unwrap();
        assert!(out.get("contributionDir").is_none(), "None 不得出现在 wire");
        // 旧 manifest 残留 flowNodeTypes 字段：字段已退役，serde 忽略未知键
        let e: EntityDeclaration = serde_json::from_str(r#"{"flowNodeTypes": [{"type":"x"}]}"#).unwrap();
        assert!(e.contribution_dir.is_none());
    }

    #[test]
    fn declaration_contribution_dir_roundtrip() {
        let e: EntityDeclaration =
            serde_json::from_str(r#"{"contributionDir": "./contributes"}"#).unwrap();
        assert_eq!(e.contribution_dir.as_deref(), Some("./contributes"));
        let out = serde_json::to_value(&e).unwrap();
        assert_eq!(out["contributionDir"], "./contributes");
    }

    /// v1.1 format 扩展：树形条目（files 非空，content 空串）round-trip；
    /// 单文件条目（v1 既有 payload，无 files 键）反序列化缺省空集——旧 wire 兼容。
    #[test]
    fn contribution_entry_tree_roundtrip_and_v1_compat() {
        let tree = ContributionEntry {
            id: "explore-codebase".into(),
            content: String::new(),
            files: vec![
                ContributionFile { path: "SKILL.md".into(), content: "---\nname: x\n---".into() },
                ContributionFile { path: "eval.md".into(), content: "## 样例 1".into() },
            ],
        };
        let out = serde_json::to_value(&tree).unwrap();
        assert_eq!(out["files"][0]["path"], "SKILL.md");
        let back: ContributionEntry = serde_json::from_value(out).unwrap();
        assert_eq!(back, tree);

        // v1 单文件 payload（无 files）→ files 缺省空集；序列化不携带空 files
        let legacy: ContributionEntry =
            serde_json::from_str(r#"{"id":"read","content":"{}"}"#).unwrap();
        assert!(legacy.files.is_empty());
        let out = serde_json::to_value(&legacy).unwrap();
        assert!(out.get("files").is_none(), "空 files 不落 wire");
    }

    #[test]
    fn is_valid_contribution_dir_matrix() {
        // 合法：相对路径（带不带 ./、正反斜杠、内层 . 段均可）
        for ok in ["./contributes", "contributes", "contributes/", ".\\contributes", "./a/b"] {
            assert!(is_valid_contribution_dir(ok), "{:?} 应合法", ok);
        }
        // 非法：空/空白、绝对路径（POSIX/盘符/UNC/反斜杠形态）、.. 逃逸段
        for bad in [
            "", "  ", "/abs", "C:/x", "C:\\x", "\\\\server\\share", "..", "./..",
            "a/../b", "contributes/../..",
        ] {
            assert!(!is_valid_contribution_dir(bad), "{:?} 应拒绝", bad);
        }
    }

    #[test]
    fn command_decl_confirm_prompt_roundtrip() {
        // §4.4：两字段皆可选可同现，camelCase wire，缺省不序列化
        let base: EntityDeclaration = serde_json::from_str(r#"{"ui": {"commands": [{"id":"del","title":"删除","method":"x/delete"}]}}"#).unwrap();
        assert!(base.ui.commands[0].confirm.is_none() && base.ui.commands[0].prompt.is_none());
        let out = serde_json::to_value(&base).unwrap();
        assert!(out["ui"]["commands"][0].get("confirm").is_none());
        assert!(out["ui"]["commands"][0].get("prompt").is_none());

        // 纯 openView 本地命令：method 可省（plugin-static 菜单入口形态）
        let local: EntityDeclaration = serde_json::from_str(
            r##"{"ui": {"commands": [{"id":"open","title":"打开","openView":"#p/v"}]}}"##,
        )
        .unwrap();
        assert_eq!(local.ui.commands[0].method, None);
        assert_eq!(local.ui.commands[0].open_view.as_deref(), Some("#p/v"));

        let d: EntityDeclaration = serde_json::from_str(r##"{"ui": {"commands": [{
            "id":"rn","title":"重命名","method":"x/rename",
            "confirm": { "message": "确定删除？", "hint": "不可恢复", "confirmText": "删除" },
            "prompt": { "message": "输入新标题", "defaultValue": "${context.title}",
                         "param": "title", "confirmText": "重命名" }
        }]}}"##).unwrap();
        let c = &d.ui.commands[0];
        assert_eq!(c.confirm.as_ref().unwrap().message, "确定删除？");
        assert_eq!(c.confirm.as_ref().unwrap().confirm_text, "删除");
        let p = c.prompt.as_ref().unwrap();
        assert_eq!(p.param, "title");
        assert_eq!(p.default_value, "${context.title}");
        let v = serde_json::to_value(c).unwrap();
        assert_eq!(v["prompt"]["defaultValue"], "${context.title}");
        // 未知字段丢弃向前兼容
        let d2: EntityDeclaration = serde_json::from_str(r#"{"ui": {"commands": [{"id":"x","title":"x","method":"m","prompt":{"message":"m","param":"p","futureField":1}}]}}"#).unwrap();
        assert!(d2.ui.commands[0].prompt.is_some());
    }

    #[test]
    fn is_valid_extension_point_matrix() {
        for ok in ["tools", "flow-node-types", "agents", "a1"] {
            assert!(is_valid_extension_point(ok), "{:?} 应合法", ok);
        }
        for bad in ["", "Tools", "flow_node_types", "a/b", "..", "a b"] {
            assert!(!is_valid_extension_point(bad), "{:?} 应拒绝", bad);
        }
    }

    // ── requires 声明：target 主键（未公开的设计文档 §4.3）──

    #[test]
    fn requires_decl_full_fields() {
        let e: EntityDeclaration = serde_json::from_str(
            r##"{"requires": [{
                "target": "#core-config",
                "methods": ["config/get", "config/set"],
                "description": "读取并持久化配置"
            }]}"##,
        )
        .unwrap();
        let r = &e.requires[0];
        assert_eq!(r.target, "#core-config");
        assert_eq!(r.methods, vec!["config/get".to_string(), "config/set".to_string()]);
        assert_eq!(r.description, "读取并持久化配置");
    }

    #[test]
    fn requires_decl_minimal_declaration_is_single_grant() {
        // 最小合法声明 {target} 恰好就是一个 grant；methods/description 可选
        let e: EntityDeclaration =
            serde_json::from_str(r##"{"requires": [{"target": "#host"}]}"##).unwrap();
        assert_eq!(e.requires[0].target, "#host");
        assert!(e.requires[0].methods.is_empty());
        assert!(e.requires[0].description.is_empty());
    }

    #[test]
    fn requires_decl_serializes_target_primary_shape() {
        // entity/list 输出形状契约：requires 条目为 {target, methods, description}
        let mut e = EntityDeclaration::default();
        e.requires.push(RequiresDecl {
            target: "#core-workspace".into(),
            methods: vec!["workspace/notifyProject".into()],
            description: String::new(),
        });
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["requires"][0]["target"], "#core-workspace");
        assert_eq!(json["requires"][0]["methods"][0], "workspace/notifyProject");
        assert!(json["requires"][0].get("method").is_none());
        assert!(json["requires"][0].get("schema").is_none());
    }

    #[test]
    fn requires_decl_rejects_legacy_method_key() {
        // 旧 method 主键（{"method": "x"}）必须拒绝——target 是必填授权单元，
        // 由 serde 直接拒绝缺 target 的条目（仓库 manifest 已全部迁移，无兼容保留）。
        assert!(
            serde_json::from_str::<EntityDeclaration>(r#"{"requires": [{"method": "config/get"}]}"#)
                .is_err()
        );
        // 空对象同样拒绝
        assert!(serde_json::from_str::<EntityDeclaration>(r#"{"requires": [{}]}"#).is_err());
    }

    // ── 模式伪 target（'~' 标记，2026-09-12 修订）：形状校验 ──

    #[test]
    fn requires_target_accepts_anchored_pattern() {
        assert!(is_pattern_target("~^[^#]"));
        assert!(is_valid_requires_target("~^[^#]")); // relay：全体 WS 用户
        assert!(is_valid_requires_target("~^#key-")); // 全体 TCP 设备
        assert!(is_valid_requires_target("~^#plugin-ai-")); // AI 插件群
    }

    #[test]
    fn requires_target_rejects_malformed_pattern() {
        // 未锚定：会子串过宽匹配（~#core-fs 命中 #core-fsx）
        assert!(!is_valid_requires_target("~#core-fs"));
        // 空模式体
        assert!(!is_valid_requires_target("~^"));
        // WS 用户名（无 # 前缀）不可作为静态 target——静态 target 必须 #/~ 开头，
        // username 建号即无 #，按构造不相交（用户授权由 scope/Explicit 承载）
        assert!(!is_valid_requires_target("alice"));
        // 形状校验是必要条件：~^[unclosed 形状合法，编译校验在 Router 写路径
        assert!(is_valid_requires_target("~^[unclosed"));
    }

    #[test]
    fn requires_target_accepts_precise_client_target() {
        // 2026-11-12 裁决：精确客户端 target 可静态声明（固定端点是部署可知拓扑，
        // 精确声明更最小权限）；动态类别场景仍走 '~' 模式伪 target（见上）
        assert!(is_valid_requires_target("#client-stdio"));
        assert!(is_valid_requires_target("#key-device-1"));
        // 注意区分：插件自身注册 id 占用 #client-/#key- 前缀仍被拒——
        // 那是各注册处的 id 校验（is_valid_external_plugin_id 等），不属本函数
    }

    #[test]
    fn user_helper_defaults_category() {
        assert_eq!(EntityDeclaration::user().category, vec!["user".to_string()]);
    }

    // ── 插件贡献点 v2：ui 节点 ──

    #[test]
    fn ui_contributions_default_empty() {
        let e: EntityDeclaration = serde_json::from_str(r#"{}"#).unwrap();
        assert!(e.ui.commands.is_empty() && e.ui.views.is_empty());
        assert!(e.ui.title_bar.menus.is_empty() && e.ui.title_bar.top_level_menu.is_none());
        assert!(e.ui.settings.is_empty());
    }

    // ── ui.settings 贡献（schema-only 增量，向后兼容）──

    #[test]
    fn ui_contributions_settings_default_empty_for_old_manifest() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"commands": [{"id":"x","title":"X","method":"m/ping"}]}}"#,
        )
        .unwrap();
        assert!(e.ui.settings.is_empty());
    }

    #[test]
    fn ui_contributions_parses_settings_domains() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{
                "ui": {
                    "settings": [
                        {
                            "id": "models",
                            "label": "模型配置",
                            "category": "water",
                            "icon": "🌊",
                            "order": 10,
                            "scope": "global",
                            "schema": {
                                "defaultModel": {
                                    "type": "string", "default": "kimi",
                                    "description": "默认模型",
                                    "unknownFutureField": 1
                                },
                                "temperature": { "type": "number", "default": 0.7, "min": 0, "max": 2 }
                            }
                        }
                    ]
                }
            }"#,
        )
        .unwrap();

        let d = &e.ui.settings[0];
        assert_eq!(d.id, "models");
        assert_eq!(d.label, "模型配置");
        assert_eq!(d.category.as_deref(), Some("water"));
        assert_eq!(d.order, Some(10));
        assert_eq!(d.scope.as_deref(), Some("global"));
        // schema 透传：字段原样保留（含未知字段，校验归前端）
        assert_eq!(d.schema["defaultModel"]["type"], "string");
        assert_eq!(d.schema["defaultModel"]["default"], "kimi");
        assert_eq!(d.schema["temperature"]["max"], 2);
        assert!(d.schema["defaultModel"].get("unknownFutureField").is_some());
    }

    #[test]
    fn ui_contributions_settings_serde_roundtrip_camel_case() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"settings": [{"id":"m","label":"M","order":5,
                        "schema": {"f": {"type":"boolean","default":true}}}]}}"#,
        )
        .unwrap();
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["ui"]["settings"][0]["id"], "m");
        assert_eq!(json["ui"]["settings"][0]["schema"]["f"]["default"], true);
        // camelCase 契约（roundtrip 后字段不丢）
        let rt: EntityDeclaration = serde_json::from_value(json).unwrap();
        assert_eq!(rt.ui.settings[0].order, Some(5));
        assert_eq!(rt.ui.settings[0].schema["f"]["type"], "boolean");
    }

    #[test]
    fn ui_contributions_settings_old_manifest_omits_view_and_keywords_keys() {
        // §3.2：skip_serializing_if 保证旧 manifest 的 wire 不出现 "view":null /
        // "keywords":null（前端按真值判断，null 会把所有声明式域误判为 page 型）
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"settings": [{"id":"m","label":"M","category":"c","order":5,
                        "scope":"global","schema": {"f": {"type":"boolean"}}}]}}"#,
        )
        .unwrap();
        assert!(e.ui.settings[0].view.is_none() && e.ui.settings[0].keywords.is_none());
        let out = serde_json::to_value(&e).unwrap();
        assert!(out["ui"]["settings"][0].get("view").is_none());
        assert!(out["ui"]["settings"][0].get("keywords").is_none());
    }

    #[test]
    fn ui_contributions_settings_view_keywords_roundtrip() {
        // page 型域（§3.1）：view 引用视图全名、keywords 纯搜索元数据，roundtrip 值相等
        let e: EntityDeclaration = serde_json::from_str(
            r##"{"ui": {"settings": [{"id":"tunnel-page","label":"云端中转","icon":"☁️","order":10,
                        "view":"#plugin-cloud-tunnel/settings","keywords":["隧道","中转"],
                        "futureField": 1}]}}"##,
        )
        .unwrap();
        let d = &e.ui.settings[0];
        assert_eq!(d.view.as_deref(), Some("#plugin-cloud-tunnel/settings"));
        assert_eq!(d.keywords, Some(vec!["隧道".to_string(), "中转".to_string()]));
        // wire camelCase 原样携带；域级未知字段丢弃向前兼容
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["ui"]["settings"][0]["view"], "#plugin-cloud-tunnel/settings");
        assert_eq!(json["ui"]["settings"][0]["keywords"][1], "中转");
        assert!(json["ui"]["settings"][0].get("futureField").is_none());
        let rt: EntityDeclaration = serde_json::from_value(json).unwrap();
        assert_eq!(rt.ui.settings[0].view, d.view);
        assert_eq!(rt.ui.settings[0].keywords, d.keywords);
    }

    #[test]
    fn ui_contributions_parses_commands_and_title_bar() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{
                "name": "Claude Code AI",
                "ui": {
                    "commands": [
                        { "id": "newSession", "title": "新建会话", "category": "AI",
                          "method": "ai/newSession", "openView": "ai-assistant",
                          "shortcut": "Ctrl+Alt+N", "params": {"a": 1} }
                    ],
                    "titleBar": {
                        "menus": {
                            "tools": [ { "command": "newSession", "group": "ai", "title": "新建 AI 会话" } ],
                            "$self": [ { "command": "newSession" } ]
                        },
                        "topLevelMenu": { "title": "AI" },
                        "toolbar": [ { "icon": "▶", "title": "新建会话", "action": "cmd:newSession", "order": 10 } ]
                    },
                    "leftIconBar": {
                        "top": [ { "icon": "🤖", "title": "AI 助手", "action": "view:ai-assistant", "id": "ai-assistant", "order": 40 } ]
                    }
                }
            }"#,
        )
        .unwrap();

        let cmd = &e.ui.commands[0];
        assert_eq!(cmd.id, "newSession");
        assert_eq!(cmd.method.as_deref(), Some("ai/newSession"));
        assert_eq!(cmd.open_view.as_deref(), Some("ai-assistant"));
        assert_eq!(cmd.shortcut.as_deref(), Some("Ctrl+Alt+N"));
        assert!(cmd.params.is_some());

        let tb = &e.ui.title_bar;
        assert_eq!(tb.menus["tools"][0].command, "newSession");
        assert_eq!(tb.menus["tools"][0].group.as_deref(), Some("ai"));
        assert_eq!(tb.menus["$self"][0].command, "newSession");
        assert_eq!(tb.top_level_menu.as_ref().unwrap().title, "AI");
        assert_eq!(tb.toolbar[0].action, "cmd:newSession");
        assert_eq!(tb.toolbar[0].order, Some(10));

        assert_eq!(e.ui.left_icon_bar.top[0].action, "view:ai-assistant");
        assert_eq!(e.ui.left_icon_bar.top[0].id.as_deref(), Some("ai-assistant"));
    }

    #[test]
    fn ui_view_decl_three_entry_forms() {
        // component（内建组件引用）/ hosted / url 三选一（互斥校验在前端注册处）
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"views": [
                {"id":"a","title":"A","component":"ai-assistant/AiAssistantView.vue","defaultTarget":"right"},
                {"id":"b","title":"B","hosted":"web/"},
                {"id":"c","title":"C","url":"http://127.0.0.1:7100/"}
            ]}}"#,
        )
        .unwrap();
        let v = &e.ui.views;
        assert_eq!(v[0].component.as_deref(), Some("ai-assistant/AiAssistantView.vue"));
        assert!(v[0].hosted.is_none() && v[0].url.is_none());
        assert_eq!(v[1].hosted.as_deref(), Some("web/"));
        assert_eq!(v[2].url.as_deref(), Some("http://127.0.0.1:7100/"));
        assert_eq!(v[0].default_target.as_deref(), Some("right"));
    }

    #[test]
    fn ui_view_decl_full_fields_survive_roundtrip() {
        // 漂移哨兵：views.json 支持的展示字段必须在 UiViewDecl 有对应透传，
        // 且经 entity 序列化下发后原样到达前端（否则插件 manifest 声明会被静默丢弃）。
        // 前端 ViewDefinition 新增展示字段而此处未加字段时，本测试是提醒点。
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"views": [{
                "id":"a","title":"A","component":"ai-assistant/AiAssistantView.vue",
                "singleton":true,"closable":true,"defaultTarget":"dialog","showHeader":true,
                "headerActions":[{"id":"refresh","icon":"↻","event":"a/refresh"}],
                "dialog":{"width":"480px","height":"60vh","closeOnOverlay":false},
                "panelSize":{"width":360,"height":280},
                "editable":true,"contextMenu":"custom"
            }]}}"#,
        )
        .unwrap();
        let v = &e.ui.views[0];
        assert_eq!(v.dialog.as_ref().unwrap()["closeOnOverlay"], false);
        assert_eq!(v.dialog.as_ref().unwrap()["width"], "480px");
        assert_eq!(v.panel_size.as_ref().unwrap()["width"], 360);
        assert_eq!(v.panel_size.as_ref().unwrap()["height"], 280);
        assert_eq!(v.editable, Some(true));
        assert_eq!(v.context_menu.as_deref(), Some("custom"));
        // 序列化形状（前端镜像契约）：camelCase 键名原样下发
        let json = serde_json::to_value(&e).unwrap();
        let out = &json["ui"]["views"][0];
        assert_eq!(out["dialog"]["closeOnOverlay"], false);
        assert_eq!(out["dialog"]["height"], "60vh");
        assert_eq!(out["panelSize"]["width"], 360);
        assert_eq!(out["editable"], true);
        assert_eq!(out["contextMenu"], "custom");
        // 老manifest不带新字段照常反序列化（serde default 向后兼容）
        let old: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"views": [{"id":"b","title":"B","hosted":"web/"}]}}"#,
        )
        .unwrap();
        assert!(old.ui.views[0].dialog.is_none());
        assert!(old.ui.views[0].panel_size.is_none());
        assert!(old.ui.views[0].editable.is_none());
        assert!(old.ui.views[0].context_menu.is_none());
    }

    #[test]
    fn ui_contributions_serde_roundtrip_camel_case() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"commands": [{"id":"x","title":"X","method":"m/ping"}],
                        "intentRouting": [{"intent":"open-file","routes":{".ipynb":"notebook"}}],
                        "statusBar": {"right":[{"id":"s","viewId":"p/s","order":3}]}}}"#,
        )
        .unwrap();
        let json = serde_json::to_value(&e).unwrap();
        // camelCase 序列化契约（与前端 config 文件名镜像）
        assert!(json["ui"]["commands"][0]["method"].is_string());
        assert!(json["ui"]["intentRouting"][0]["routes"][".ipynb"].is_string());
        assert_eq!(json["ui"]["statusBar"]["right"][0]["viewId"], "p/s");
    }

    // ── 扩展点声明 contributionPoints（camelCase 契约——owner 声明制发现面）──

    #[test]
    fn contribution_points_camel_case_parse_and_roundtrip() {
        // manifest 侧驼峰声明必须落在 contribution_points（曾因缺 rename 被
        // serde 静默丢弃 → info/extensionPoints 恒空 → 贡献点面板无数据）
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"contributionPoints": ["tools", "agents"], "contributionDir": "./contributes"}"#,
        )
        .unwrap();
        assert_eq!(e.contribution_points, vec!["tools".to_string(), "agents".to_string()]);
        assert_eq!(e.contribution_dir.as_deref(), Some("./contributes"));
        // 序列化同驼峰（与 contributionDir 同款契约）
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["contributionPoints"][0], "tools");
        assert!(json.get("contribution_points").is_none());
        // 老声明（缺字段）照常空集——向后兼容
        let old: EntityDeclaration = serde_json::from_str(r#"{"name":"x"}"#).unwrap();
        assert!(old.contribution_points.is_empty());
    }

    // ── phase15：ui.contextMenus 贡献（schema-only 增量，向后兼容）──

    #[test]
    fn context_menus_default_empty_for_old_manifest() {
        // 老 manifest 无 contextMenus 字段照常反序列化为空 map（向后兼容，
        // 区别于贡献点 v1 的不兼容改版）
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"commands": [{"id":"x","title":"X","method":"m/ping"}]}}"#,
        )
        .unwrap();
        assert!(e.ui.context_menus.is_empty());
    }

    #[test]
    fn context_menus_item_decl_roundtrip_camel_case() {
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"ui": {"contextMenus": {
                "view/ai-sessions/item/context": [
                    { "command": "openSessionSettings", "group": "9_plugin",
                      "order": 2, "when": "tabCount > 1",
                      "checked": "layout.panelLeftDisplayMode == 'floating'" },
                    { "command": "bare" }
                ],
                "editor/tab/context": [
                    { "command": "closeTab", "when": "resourceIsFolder" }
                ]
            }}}"#,
        )
        .unwrap();

        let items = &e.ui.context_menus["view/ai-sessions/item/context"];
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].command, "openSessionSettings");
        assert_eq!(items[0].group.as_deref(), Some("9_plugin"));
        assert_eq!(items[0].order, Some(2));
        assert_eq!(items[0].when.as_deref(), Some("tabCount > 1"));
        assert_eq!(
            items[0].checked.as_deref(),
            Some("layout.panelLeftDisplayMode == 'floating'")
        );
        // 缺省 group/order/when/checked 为 None
        assert_eq!(items[1].command, "bare");
        assert!(items[1].group.is_none() && items[1].order.is_none() && items[1].when.is_none() && items[1].checked.is_none());

        // 序列化契约：camelCase 键（与前端 context-menus.json / TS 类型镜像）
        let json = serde_json::to_value(&e).unwrap();
        let out = &json["ui"]["contextMenus"]["view/ai-sessions/item/context"][0];
        assert_eq!(out["command"], "openSessionSettings");
        assert_eq!(out["group"], "9_plugin");
        assert_eq!(out["order"], 2);
        assert_eq!(out["when"], "tabCount > 1");
        assert_eq!(out["checked"], "layout.panelLeftDisplayMode == 'floating'");

        // roundtrip 无损
        let back: EntityDeclaration = serde_json::from_value(json).unwrap();
        assert_eq!(back.ui.context_menus, e.ui.context_menus);
    }

    #[test]
    fn context_menus_full_manifest_regression() {
        // 既有字段（views/commands/titleBar）与 contextMenus 共存回归
        let e: EntityDeclaration = serde_json::from_str(
            r#"{"name":"p","ui": {
                "views": [{"id":"v","title":"V","url":"http://x/"}],
                "commands": [{"id":"c","title":"C","method":"m"}],
                "titleBar": {"menus": {"tools": [{"command":"c"}]}},
                "contextMenus": {"statusbar/item/context": [{"command":"c"}]}
            }}"#,
        )
        .unwrap();
        assert_eq!(e.ui.views.len(), 1);
        assert_eq!(e.ui.commands.len(), 1);
        assert_eq!(e.ui.title_bar.menus["tools"].len(), 1);
        assert_eq!(e.ui.context_menus["statusbar/item/context"][0].command, "c");
    }
}
