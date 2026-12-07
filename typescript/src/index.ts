// @melon-work/rpc：melon 协议的统一 RPC 核心（TypeScript）。
//
// 行为契约与 Rust 版 melon-rpc 一致。本包是该契约在 TS 侧的实现，与 Rust 的
// `melon-rpc` 同构，两端跑同一份测试向量（test-tools/rpc-vectors/）。
//
// 核心零 IO：`RpcEndpoint` 是一个纯状态机——出站帧经 `Transport` 交给适配层，入站帧由适配层
// 调用 `RpcEndpoint.onFrame` 投递。连接、重连、握手、凭据等策略都留在适配层。
//
// 与 Rust 侧的两处语言性差异：
// - 没有 drop：Rust 里「future 被丢弃即取消」在这里由 `abandon()` 或 `AbortSignal` 承担；
// - 没有确定性析构：响应方「移出任务表」由 `IncomingRequest.release()` 显式表达。

export { FRAME_MODES, isFrameMode } from './types'
export type {
  CallErrorKind,
  CallOutput,
  CallResult,
  Frame,
  FrameHeader,
  FrameMode,
  JsonId,
  Payload,
  ProgressEvent,
  RpcErrorShape,
  StreamEvent,
} from './types'

export { CodecError, RespondError, RpcCallError, SendError } from './errors'
export type { RespondErrorReason, RpcCallErrorDetail, SendErrorReason } from './errors'

export { HEADER_NAMES, FrameDecoder, MAX_BINARY_LENGTH, MAX_FRAME_PAYLOAD, encodeFrame } from './codec'
export { CANCEL_BODY, CANCELLED_CODE } from './jsonrpc'
export { HEARTBEAT_INTERVAL_MS, IncomingRequest } from './responder'
export type { HeartbeatHandle, IncomingNotification } from './responder'
export { CallStream, RpcEndpoint } from './endpoint'
export type { CallOptions, Inbound, PendingCall, RpcConfig } from './endpoint'
export type { CallRequest, Timers } from './caller'
export type { Transport } from './transport'
