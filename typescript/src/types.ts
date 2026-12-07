// 核心类型：帧、载荷与调用结果。行为契约与 Rust 版 melon-rpc 一致。

import type { RpcCallError } from './errors'

/** 帧模式：线上取值恰为五个小写值，精确匹配（规范 CD-2） */
export type FrameMode = 'notify' | 'cancel' | 'heartbeat' | 'progress' | 'final'

export const FRAME_MODES: readonly FrameMode[] = ['notify', 'cancel', 'heartbeat', 'progress', 'final']

export function isFrameMode(value: string): value is FrameMode {
  return (FRAME_MODES as readonly string[]).includes(value)
}

export interface FrameHeader {
  /** 目标端点；请求与通知帧必填，回复帧不带 */
  target?: string
  /** 发起方端点 id。核心产出的帧恒不设，由适配层或 transport 注入 */
  source?: string
  /** 路由关联 id：调用方写 raw，响应方原样回带 Router 的组装 id */
  routeId?: string
  /** 缺省时按方向分：请求＝普通调用，响应＝final */
  mode?: FrameMode
  /** 未识别的头部，按出现顺序，允许重复 */
  ext: [string, string][]
}

/** 一个线上帧：header 决定路由，body 与 binary 是两段独立载荷 */
export interface Frame {
  header: FrameHeader
  /** 主载荷原始字节，Core 不解析 */
  body: Uint8Array
  /** 帧尾裸数据，永不拼入 body */
  binary?: Uint8Array
}

/** 两段独立载荷（规范 §1.4） */
export interface Payload {
  body: Uint8Array
  binary?: Uint8Array
}

/** JSON-RPC id 的两种合法形态。数字只出现在入站请求上，原样回带 */
export type JsonId = string | number

export interface RpcErrorShape {
  code: number
  message: string
  data?: unknown
}

/** 调用没有收敛为结果时的分类，与规范 §5 的 kind 一一对应 */
export type CallErrorKind =
  | 'rpcError'
  | 'timeout'
  | 'cancelled'
  | 'closed'
  | 'decode'
  | 'notReady'
  | 'invalidInput'
  | 'rawConflict'

/** 调用成功：JSON-RPC result 与可选的帧尾 binary */
export interface CallOutput {
  result: unknown
  binary?: Uint8Array
}

/** 过程事件：载荷原样交付，核心不解析（规范 M-7） */
export interface ProgressEvent {
  raw: string
  payload: Payload
  ext: [string, string][]
}

/** 调用的终态 */
export type CallResult = { ok: true; output: CallOutput } | { ok: false; error: RpcCallError }

/** 流式调用的事件 */
export type StreamEvent =
  | { kind: 'progress'; event: ProgressEvent }
  | { kind: 'final'; result: CallResult }

export function emptyPayload(): Payload {
  return { body: new Uint8Array(0) }
}

export function payloadOf(frame: Frame): Payload {
  return frame.binary ? { body: frame.body, binary: frame.binary } : { body: frame.body }
}

export function frameFromPayload(
  header: Omit<FrameHeader, 'ext'> & { ext?: [string, string][] },
  payload: Payload,
): Frame {
  const { ext, ...rest } = header
  return {
    header: { ...rest, ext: ext ?? [] },
    body: payload.body,
    binary: payload.binary,
  }
}
