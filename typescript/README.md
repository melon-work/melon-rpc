# @melon-work/rpc

The TypeScript implementation of the protocol SDK of [Melon Work](https://github.com/melon-work/melon), an open-source AI assistant for development and everyday work.

Melon endpoints talk to each other with LSP-style framed JSON-RPC 2.0 messages: `Content-Length` based frames, an optional binary payload, and `Route-Id` and `Mode` headers that carry notifications, cancellation, progress and heartbeats. This package is what a TypeScript client or plugin needs in order to speak that protocol correctly.

It implements the same contract as the Rust crates in the [melon-rpc](https://github.com/melon-work/melon-rpc) repository. Both implementations run the same test vectors, so their behaviour stays in step.

## Install

In a TypeScript project that bundles its dependencies (Vite, for example):

```sh
npm install @melon-work/rpc
```

The package ships TypeScript source behind a single entry, `@melon-work/rpc`, and has no dependencies of its own.

## Usage

The endpoint does no I/O of its own. Give it a `Transport` that writes frames to your connection, and feed it the frames you read back. `socket` below stands for that connection: a WebSocket, or whatever else carries the bytes.

```ts
import { encodeFrame, FrameDecoder, RpcEndpoint, type Transport } from '@melon-work/rpc'

const transport: Transport = {
  async send(frame) {
    socket.send(encodeFrame(frame))
  },
  trySend(frame) {
    socket.send(encodeFrame(frame))
  },
}

const endpoint = new RpcEndpoint(transport, { defaultCallTimeoutMs: 10_000 })

// Bytes read from the connection: split them into frames, then hand each frame to the endpoint
const decoder = new FrameDecoder()

async function onBytes(bytes: Uint8Array): Promise<void> {
  for (const frame of decoder.push(bytes)) {
    const inbound = await endpoint.onFrame(frame)
    if (inbound.kind === 'request') {
      // An incoming request must be answered exactly once
      await inbound.request.respond({ echo: inbound.request.params })
    }
  }
}

// Make a call and wait for its result
const output = await endpoint.call('#my-plugin', 'sum', { a: 1, b: 2 })
console.log(output.result)
```

`call` rejects with a `RpcCallError` whenever the call does not end in a result: an RPC error, a timeout, a cancellation, a closed connection or a malformed response.

## What else is exported

| Export | Purpose |
|--------|---------|
| `encodeFrame`, `FrameDecoder` | Serialise a frame to bytes; split an incoming byte stream back into frames |
| `callWith`, `callStreaming` | Start a call and keep its handle. `cancel()` on it asks the other side to stop; a streaming call yields progress events before the final result |
| `IncomingRequest` | An incoming request: `respond`, `respondError`, `progress`, `cancelled`, `release` |
| `RpcCallError`, `SendError`, `RespondError`, `CodecError` | Error types |
| `Frame`, `FrameHeader`, `Payload`, `CallOutput` | Types for frames, payloads and call results |

## Documentation

The [melon-rpc repository](https://github.com/melon-work/melon-rpc) documents the frame format and the Rust implementation. Its README is also available [in Chinese](https://github.com/melon-work/melon-rpc/blob/main/README.zh-CN.md).

## License

[Apache-2.0](https://github.com/melon-work/melon-rpc/blob/main/LICENSE)
