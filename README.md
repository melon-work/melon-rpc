# melon-rpc

**English** | [简体中文](./README.zh-CN.md)

The protocol SDK of [Melon Work](https://github.com/melon-work/melon), implemented twice from one shared test suite: once in Rust, once in TypeScript.

Melon endpoints talk to each other with LSP-style framed JSON-RPC 2.0 messages: `Content-Length` based frames, an optional binary payload, and `Route-Id` and `Mode` headers that carry notifications, cancellation, progress and heartbeats. This repository is what a client or a plugin needs in order to speak that protocol correctly.

## Layout

The top-level directories are named by language. `test-tools/` is shared by both implementations.

| Path | Contents |
|------|----------|
| `rust/melon-protocol` | Frames, codec, JSON-RPC message and entity types, error codes, permission types. The crate version is the **protocol version**. |
| `rust/melon-rpc` | The Rust RPC core. `RpcEndpoint` is a pure state machine with no I/O. Transports, and `PluginRpc`, the adapter that stdio plugins use, are built on top of it. |
| `rust/melon-client` | A WebSocket client built on the core. It uses rustls and trusts self-signed certificates on first use. |
| `typescript/` | `@melon-work/rpc`, the TypeScript implementation of the same contract. |
| `test-tools/rpc-vectors/` | JSON test vectors. Both implementations run the same files, so a behaviour change made on one side but not the other fails a test. |
| `test-tools/kdf-vector.json` | Golden vector for the key derivation used by derived credentials. A test in `melon-client` asserts against it. |

The core does no I/O of its own. Outbound frames are handed to a `Transport` that the adapter owns, and inbound frames are delivered with `RpcEndpoint::on_frame` (`onFrame` in TypeScript). Connecting, reconnecting and credentials belong to the adapter.

One test is not part of this repository: the WebSocket integration test of `melon-client` relies on a mock server from the Melon host, whose source is not published.

## Build and test

Rust, with a recent stable toolchain:

```sh
cargo test --workspace
```

TypeScript, with Node 20 or later:

```sh
cd typescript
npm install
npm test
```

## Using the SDK in a plugin

Clone this repository next to your plugin and point the path dependencies at it:

```toml
[dependencies]
melon-protocol = { path = "../../melon-rpc/rust/melon-protocol" }
melon-rpc = { path = "../../melon-rpc/rust/melon-rpc" }
```

Or depend on a tagged revision. Replace `<tag>` with one of this repository's tags:

```toml
[dependencies]
melon-protocol = { git = "https://github.com/melon-work/melon-rpc", tag = "<tag>" }
melon-rpc = { git = "https://github.com/melon-work/melon-rpc", tag = "<tag>" }
```

## Installing the TypeScript package

In a TypeScript project that bundles its dependencies (Vite, for example):

```sh
npm install @melon-work/rpc
```

The package is [@melon-work/rpc on npm](https://www.npmjs.com/package/@melon-work/rpc). It ships TypeScript source behind a single entry, `@melon-work/rpc`, and has no dependencies of its own.

## About this repository

Melon Work is developed in one repository and published as tagged snapshots, without commit history. The other published parts are [melon-ui](https://github.com/melon-work/melon-ui), [water](https://github.com/melon-work/water), [melon-plugins](https://github.com/melon-work/melon-plugins) and the [melon](https://github.com/melon-work/melon) release repository.

## License

[Apache-2.0](./LICENSE)
