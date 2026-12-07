// 错误模型（规范 §5）：全部继承 Error，既保留 instanceof Error 与 .message，
// 又带上可供程序判别的 kind / code。

import type { CallErrorKind } from './types'

const DEFAULT_MESSAGE: Record<CallErrorKind, string> = {
  rpcError: 'rpc error',
  timeout: 'call timeout',
  cancelled: 'cancelled',
  closed: 'connection closed',
  decode: 'terminal payload is not a valid response',
  notReady: 'transport unavailable',
  invalidInput: 'invalid call parameter',
  rawConflict: 'raw or id already in flight',
}

export interface RpcCallErrorDetail {
  /** 仅 rpcError：线上错误码 */
  code?: number
  /** 仅 rpcError：线上 message */
  message?: string
  /** 仅 rpcError：线上 data */
  data?: unknown
  /** 仅 decode / invalidInput：细节说明 */
  detail?: string
}

/** 调用没有收敛为结果。`kind` 与规范 §5 一一对应。 */
export class RpcCallError extends Error {
  readonly kind: CallErrorKind
  readonly code: number | undefined
  readonly data: unknown

  constructor(kind: CallErrorKind, detail: RpcCallErrorDetail = {}) {
    const base = detail.message ?? DEFAULT_MESSAGE[kind]
    super(detail.detail ? `${base}: ${detail.detail}` : base)
    this.name = 'RpcCallError'
    this.kind = kind
    this.code = detail.code
    this.data = detail.data
  }
}

export type SendErrorReason = 'full' | 'closed'

/** 出站帧没能交给传输层 */
export class SendError extends Error {
  readonly reason: SendErrorReason

  constructor(reason: SendErrorReason) {
    super(reason === 'full' ? 'transport queue full' : 'transport closed')
    this.name = 'SendError'
    this.reason = reason
  }
}

export type RespondErrorReason = 'alreadyFinal' | 'send'

/** 回复入站请求失败 */
export class RespondError extends Error {
  readonly reason: RespondErrorReason
  readonly cause: unknown

  constructor(reason: RespondErrorReason, cause?: unknown) {
    super(reason === 'alreadyFinal' ? 'final already sent for this request' : 'failed to send final')
    this.name = 'RespondError'
    this.reason = reason
    this.cause = cause
  }
}

/** 帧编解码失败；消息与 Rust 的 melon-protocol codec 保持同一组关键词 */
export class CodecError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'CodecError'
  }
}
