# melon-rpc

[English](./README.md) | **简体中文**

[Melon Work](https://github.com/melon-work/melon) 的协议 SDK。同一份测试集，两次实现：一次用 Rust，一次用 TypeScript。

Melon 的各个端点之间用 LSP 风格的分帧 JSON-RPC 2.0 消息通信：基于 `Content-Length` 的帧、可选的二进制载荷，以及承载通知、取消、进度和心跳的 `Route-Id` 与 `Mode` 头。客户端或插件要正确地说这套协议，需要的东西都在这个仓库里。

## 目录结构

顶层目录按语言划分，`test-tools/` 由两个实现共用。

| 路径 | 内容 |
|------|------|
| `rust/melon-protocol` | 帧、编解码、JSON-RPC 消息与实体类型、错误码、权限类型。这个 crate 的版本号就是**协议版本**。 |
| `rust/melon-rpc` | Rust 侧的 RPC 核心。`RpcEndpoint` 是一个不做任何 I/O 的纯状态机。传输层，以及 stdio 插件使用的适配层 `PluginRpc`，都建立在它之上。 |
| `rust/melon-client` | 建立在核心之上的 WebSocket 客户端。使用 rustls，对自签证书采用首次使用即信任。 |
| `typescript/` | `@melon-work/rpc`，同一份契约的 TypeScript 实现。 |
| `test-tools/rpc-vectors/` | JSON 测试向量。两个实现跑的是同一批文件，一侧改了行为而另一侧没有跟上，测试就会失败。 |
| `test-tools/kdf-vector.json` | 派生凭据所用密钥派生的基准向量。`melon-client` 里有一个测试对它断言。 |

核心自身不做 I/O。出站帧交给由适配层持有的 `Transport`，入站帧通过 `RpcEndpoint::on_frame`（TypeScript 里是 `onFrame`）投递。连接、重连和凭据都属于适配层。

有一个测试不在这个仓库里：`melon-client` 的 WebSocket 集成测试依赖 Melon 宿主里的一个 mock 服务端，宿主的源码没有公开。

## 构建与测试

Rust，使用较新的稳定版工具链：

```sh
cargo test --workspace
```

TypeScript，Node 20 或更高版本：

```sh
cd typescript
npm install
npm test
```

## 在插件中使用

把这个仓库克隆到你的插件旁边，然后把路径依赖指向它：

```toml
[dependencies]
melon-protocol = { path = "../../melon-rpc/rust/melon-protocol" }
melon-rpc = { path = "../../melon-rpc/rust/melon-rpc" }
```

也可以直接依赖某个标签。把 `<tag>` 换成本仓库的任一标签：

```toml
[dependencies]
melon-protocol = { git = "https://github.com/melon-work/melon-rpc", tag = "<tag>" }
melon-rpc = { git = "https://github.com/melon-work/melon-rpc", tag = "<tag>" }
```

## 安装 TypeScript 包

在会打包依赖的 TypeScript 项目里（例如 Vite）：

```sh
npm install @melon-work/rpc
```

这个包就是 npm 上的 [@melon-work/rpc](https://www.npmjs.com/package/@melon-work/rpc)。包里是 TypeScript 源码，只暴露一个入口 `@melon-work/rpc`，自身没有依赖。

## 关于本仓库

Melon Work 在一个仓库里开发，按标签以快照形式公开，不带提交历史。其他公开的部分是 [melon-ui](https://github.com/melon-work/melon-ui)、[water](https://github.com/melon-work/water)、[melon-plugins](https://github.com/melon-work/melon-plugins)，以及发布仓 [melon](https://github.com/melon-work/melon)。

## 许可证

[Apache-2.0](./LICENSE)
