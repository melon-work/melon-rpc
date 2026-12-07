# 共享测试向量（melon-rpc / @melon-work/rpc）

一套 JSON 向量，Rust `melon-rpc` 与 TS `@melon-work/rpc` 各跑同一份，用来防止两份实现漂移。行为依据是 `未公开的设计文档` §6；本文件补齐规范没有展开的 runner 细节，冲突时以规范为准。

| 文件 | 组 | 向量 |
|------|----|------|
| `codec.json` | K | K01–K05（5 条）：帧编解码 |
| `caller.json` | C | C01–C33（31 条；C12–C13 已随规范 D13 删除 `requestPrefix` 过渡桥退役，编号保留不复用）：调用侧状态机 |
| `responder.json` | S | S01–S12（12 条）：响应侧状态机 |

怎么跑：

- Rust，codec 组（现有 `melon-protocol` codec）：`cargo test -p melon-protocol --test rpc_vectors`
- Rust，全部三组（`melon-rpc`）：`cargo test -p melon-rpc --test rpc_vectors`
- TS，全部三组（`@melon-work/rpc`）：在 `melon-ui/` 下 `npm test -w @melon-work/rpc`

修改规则（规范 A13）：向量先于实现冻结。改向量必须同步修订规范里对应的规则；不得为了让某个实现通过而改向量。

## 1. 文件与向量

```json
{
  "schema": "melon-rpc-vectors/1",
  "group": "caller",
  "vectors": [
    { "id": "C08", "title": "…", "covers": ["R14", "R26"], "role": "caller", "access": "plugin",
      "note": "可选的补充说明", "steps": [ { "when": { … }, "then": [ … ] } ] } ]
}
```

- `role`：`codec` / `caller` / `responder`。runner 按它决定用哪条路径执行。
- `access`：`plugin`（出站帧不设 Source）或 `host`（出站帧 Source 为 `#host`）。codec 组不使用该字段。
- `id` 在全部文件内唯一；`covers` 引用规范的规则或回归编号，只作索引。
- `note` 与 `title` 是给人读的，runner 忽略。

## 2. 帧的表示

入站帧与出站期望用同一种写法：

```json
{ "target": "#t", "source": "#t", "routeId": "a:c1", "mode": "progress",
  "ext": [["X-Custom", "abc"]], "body": "{\"seq\":1}", "binaryB64": "AP8H" }
```

| 字段 | 含义 |
|------|------|
| `target` `source` `routeId` `mode` | 帧头；`mode` 取规范的五个小写值 |
| `ext` | 未识别的扩展头，按出现顺序的 `[name, value]` 数组 |
| `body` | 主载荷，UTF-8 字符串，按字节精确比较 |
| `bodyJson` | 主载荷的 JSON 值，按 JSON 语义比较（键序、空白不计） |
| `binaryB64` | 帧尾裸数据，base64 |

规则：

- **出站期望里未写的头必须不存在**；`"*"` 表示任意（含不存在）。
- 期望里既没有 `body` 也没有 `bodyJson`，表示 body 必须为空；没有 `binaryB64` 表示没有 binary；没有 `ext` 表示没有扩展头（写 `[]` 等价）。
- 入站帧（`recv`、`encode` 的输入）里不允许出现 `"*"`。`body` 与 `bodyJson` 互斥，两者都不写即空 body。
- runner 把带 `bodyJson` 的入站帧转成字节时，用紧凑编码、键序即书写顺序、非 ASCII 字符原样输出。

## 3. 动作（`when`）

每一步的 `when` 恰好是一个动作。

| 动作 | 字段 | 语义 |
|------|------|------|
| `call` | `id` `target` `method` `params`，可选 `raw` `timeoutMs` `binaryB64` `stream` | 发起调用。`id` 必须是字符串。不写 `raw` 表示显式无 raw 的兼容路径。不写 `timeoutMs` 表示不限时——接入层的缺省超时不在向量范围内。`stream` 为 true 时以流式接口消费 progress |
| `notify` | `target` `method` `params`，可选 `binaryB64` | 发通知 |
| `cancel` | `raw` | 显式取消：发取消意图，继续等待终态 |
| `abandon` | `raw` | 放弃等待，等价于 drop future 或 AbortSignal。此后该调用的结果不再观测 |
| `recv` | 帧 | 投递一帧入站 |
| `waitMs` | 毫秒数 | 虚拟时钟前进 |
| `disconnect` | — | 连接断开 |
| `transportDown` | — | 出站通道关闭（发送失败） |
| `transportUp` | — | 出站通道恢复 |
| `respond` | `routeId`，`result` 或 `error`，可选 `binaryB64` | 对先前交付的入站请求，以 JSON-RPC final 回复。id 由实现取自入站请求，向量不指定 |
| `respondRaw` | `routeId`，可选 `body` / `bodyJson` `binaryB64` | 以原始帧接口回 final；不写载荷即空 body |
| `progress` | `routeId`，可选 `body` / `bodyJson` `binaryB64` `ext` | 发 progress；不写载荷即空 Payload |
| `heartbeatStart` `heartbeatStop` | `routeId` | 为该入站请求启停心跳 |
| `drop` | `routeId` | 业务释放入站请求上下文（移出任务表）而不回复 |
| `encode` | 帧 | codec 专用：编码一帧，产出 `bytesB64` |
| `feed` | `bytesB64` | codec 专用：把一段字节喂入解码器。出现 `codecError` 后 runner 清空缓冲 |

## 4. 输出（`then`）

| 输出 | 字段 |
|------|------|
| `tx` | 一帧出站帧 |
| `settled` | `outcome` 加 `raw`（有 raw 时）或 `id`（无 raw 兼容路径）；`ok` 带 `result` 与可选 `binaryB64`，`rpcError` 带 `code` `message` `data` |
| `progress` | `raw` 与完整载荷（帧的写法，可含 `body` / `bodyJson` `binaryB64` `ext`） |
| `request` | `routeId` `source` `id` `method` `params`，可选 `binaryB64`；`id` 按 JSON 值比较 |
| `notification` | `method` `params` `source`，可选 `binaryB64` |
| `cancelRequested` | `routeId` |
| `unmatched` | 未命中帧；只有适配层选择透传时才会出现 |
| `decoded` `bytesB64` `codecError` | codec 专用；`codecError` 的值是错误消息必须包含的子串 |

- `outcome` 取规范 §5 的 kind：`ok` `rpcError` `timeout` `cancelled` `closed` `decode` `notReady` `invalidInput` `rawConflict`。
- 请求的 `params` 缺省或为 null 时，`request` 与 `notification` 交付的 `params` 为 null。
- 错误码为 `-32800` 的终态一律收敛为 `cancelled`（规范 D1、D3）。

## 5. 比较规则

- 每一步：执行 `when`，等实现与适配层静默，收集自上一步以来的全部输出，再与 `then` 比较。
- 同一步内 `tx` 之间保序（线上帧序有语义）；`tx` 与其它输出之间、其它输出相互之间不比序。比如 Rust 的守卫在 future 完成之前就把 cancel 帧发出去，而 TS 的 promise 在微任务里落定。
- `then` 缺省或为空，表示既没有出站帧也没有事件。被忽略的帧不产生任何输出。
- 未命中帧在向量里一律按丢弃处理；`unmatched` 只留给适配层的透传测试。

## 6. 时间与确定性

一切时间都是虚拟时钟，从 0 开始。`waitMs` 推进时钟；超时在「发起时刻 + `timeoutMs`」到期，到期的那一步同时产出 `timeout` 与 cancel 帧。心跳在 `heartbeatStart` 时不立即发帧，距该 Route-Id 上一次出站帧（含 progress）满一个间隔才发。

为了让向量对两份实现都成立，实现侧须满足：

- 请求 body 的序列化：键序 `jsonrpc`、`id`、`method`、`params`；紧凑编码；`params` 为 null 或缺省时不写该键；非 ASCII 字符原样输出。向量里的数字只用整数。
- cancel 帧的 body 是常量 `{"jsonrpc":"2.0","method":"$/cancel","params":{}}`（规范 CA-1）。
- 响应侧便利层生成的协议错误，message 固定为 `parse error`（`-32700`）与 `invalid request`（`-32600`）。
- codec 的错误消息须包含向量给出的子串。

Rust runner 用 tokio 的暂停时钟，TS runner 用假定时器。

## 7. runner 的做法

- 每条向量新建一个端点和一个假传输；`access` 为 `host` 时经 Host 适配器出站。
- 调用结果由独立任务等待并转成 `settled` 事件；`abandon` 即中止该任务，让 future 被 drop。
- `respond` 作用于先前交付、且仍被持有的入站请求上下文；`respondRaw` 在有这样的上下文时走上下文的原始帧接口，否则走端点的原始帧接口。
- `call` 的参数先由 runner 解码成核心的入参，解码失败按 `invalidInput` 收敛——Rust 这类静态类型语言在边界就拒绝了非字符串 id，TS 由核心校验，两端的可观测结果相同。
- 实现是单线程运行时；入站帧处理返回后让出若干次调度即视为静默。
