// 调用侧状态机（规范 §2）：pending 表、二级匹配（raw → id）、超时、取消与放弃。
//
// TS 没有 drop：Rust 里「future 被丢弃即取消」的那条语义，在这里由显式的 abandon()
// 或 AbortSignal 承担。状态迁移都是同步完成的，中途不 await，所以彼此不会交错。

import { RpcCallError } from './errors'
import {
  CANCEL_BODY,
  CANCELLED_CODE,
  parseResponseEnvelope,
  serializeRequest,
  utf8Bytes,
} from './jsonrpc'
import type { Transport } from './transport'
import type { CallResult, Frame, ProgressEvent } from './types'

/** 发起一次调用的全部入参 */
export interface CallRequest {
  target: string
  method: string
  /** null 或 undefined 时不序列化 params 键 */
  params?: unknown
  /** JSON-RPC id，恒为字符串（规范 ID-5） */
  id: string
  /** 调用方自带的 raw Route-Id；null 或 undefined 是显式的无 raw 兼容路径（规范 ID-1） */
  raw?: string | null
  /** null 或 undefined 表示不限时 */
  timeoutMs?: number | null
  binary?: Uint8Array
}

/** 定时器抽象：缺省用全局 setTimeout，测试可以换成假定时器 */
export interface Timers {
  set(callback: () => void, ms: number): unknown
  clear(handle: unknown): void
}

/** 流式调用的 progress 队列容量；满了就丢（progress 不保证完整，规范 M-8） */
export const PROGRESS_CAPACITY = 64

/** 一个在途调用在调用侧的记录。cancel 与 abandon 以它为准。 */
export interface PendingHandle {
  readonly raw: string | null
  readonly id: string
  target: string
  /** 请求帧已交给传输层；从未发出的调用没有在途路由，不需要 cancel */
  sent: boolean
  /** 终态已交付，或已本地收敛（超时、放弃、断连） */
  settled: boolean
  /** 同一调用至多一帧 cancel（规范 CA-5） */
  cancelSent: boolean
  timer: unknown
  progress: ((event: ProgressEvent) => void) | undefined
  settle: (result: CallResult) => void
}

type Via = 'raw' | 'id'

function headerOk(name: string, value: string): void {
  if (value.length === 0 || value.includes('\r') || value.includes('\n')) {
    throw new RpcCallError('invalidInput', { detail: `${name} must be non-empty and free of CR/LF` })
  }
}

/** 本地参数校验：不合规范的入参在发出任何帧之前就被拒绝 */
export function validateRequest(request: CallRequest): void {
  headerOk('id', request.id)
  headerOk('target', request.target)
  const raw = request.raw
  if (raw !== null && raw !== undefined) {
    // raw 与 Router 组装 id 的命名空间结构性不相交（规范 ID-3）
    if (raw.includes(':')) {
      throw new RpcCallError('invalidInput', { detail: "raw must not contain ':'" })
    }
    headerOk('raw', raw)
  }
}

/** 终态是取消错误（-32800）时收敛为 cancelled（规范 D1、D3） */
function rpcErrorResult(error: { code: number; message: string; data?: unknown }): CallResult {
  if (error.code === CANCELLED_CODE) return { ok: false, error: new RpcCallError('cancelled') }
  return {
    ok: false,
    error: new RpcCallError('rpcError', { code: error.code, message: error.message, data: error.data }),
  }
}

/** 命中后的终态解释（规范 §2.4 的 interpret）。raw 只负责传输关联，不豁免 Response 校验。 */
function interpret(pending: PendingHandle, frame: Frame, via: Via): CallResult {
  const envelope = parseResponseEnvelope(frame.body)
  if (!envelope) {
    return { ok: false, error: new RpcCallError('decode', { detail: 'body is not a JSON-RPC response' }) }
  }
  if (envelope.id === null) {
    // 框架错误与响应侧协议错误的 id 恒为 null：只在 raw 已命中时成立
    if (via === 'raw' && envelope.error) return rpcErrorResult(envelope.error)
    return { ok: false, error: new RpcCallError('decode', { detail: 'response id is null' }) }
  }
  // Response id 必须等于原请求的 id；不符时消费当前 pending，不再匹配其它 pending（规范 M-9）
  if (envelope.id !== pending.id) {
    return {
      ok: false,
      error: new RpcCallError('decode', {
        detail: `response id ${JSON.stringify(envelope.id)} does not match request id ${JSON.stringify(pending.id)}`,
      }),
    }
  }
  if (envelope.error) return rpcErrorResult(envelope.error)
  return {
    ok: true,
    output: { result: envelope.result === undefined ? null : envelope.result, binary: frame.binary },
  }
}

export class Caller {
  /** 带 raw 的调用，按 raw 登记 */
  private readonly byRaw = new Map<string, PendingHandle>()
  /** 无 raw 的调用，按 id 登记 */
  private readonly byIdOnly = new Map<string, PendingHandle>()
  /** 每个调用都按 JSON-RPC id 索引，id 兜底关联用 */
  private readonly byId = new Map<string, PendingHandle>()

  constructor(
    private readonly transport: Transport,
    private readonly timers: Timers,
  ) {}

  /**
   * 登记并发起一个调用。`onSettled` 在终态或本地收敛时恰好被调用一次；
   * `onProgress` 只在流式调用里给出，非流式调用忽略 progress。
   * 本地校验或登记失败时同步抛出（invalidInput、rawConflict）。
   */
  start(
    request: CallRequest,
    onSettled: (result: CallResult) => void,
    onProgress?: (event: ProgressEvent) => void,
  ): PendingHandle {
    validateRequest(request)
    const body = serializeRequest(request.id, request.method, request.params)
    const raw = request.raw ?? null
    const pending: PendingHandle = {
      raw,
      id: request.id,
      target: request.target,
      sent: false,
      settled: false,
      cancelSent: false,
      timer: undefined,
      progress: onProgress,
      settle: onSettled,
    }

    // 先登记后发送（规范 §2.3）：raw 或 id 已在途即本地拒绝
    if ((raw !== null && this.byRaw.has(raw)) || (raw === null && this.byIdOnly.has(pending.id)) || this.byId.has(pending.id)) {
      throw new RpcCallError('rawConflict')
    }
    this.byId.set(pending.id, pending)
    if (raw !== null) this.byRaw.set(raw, pending)
    else this.byIdOnly.set(pending.id, pending)

    if (request.timeoutMs !== null && request.timeoutMs !== undefined) {
      pending.timer = this.timers.set(() => this.expire(pending), request.timeoutMs)
    }

    const frame: Frame = {
      header: { ext: [], target: request.target, routeId: raw ?? undefined },
      body,
      binary: request.binary,
    }
    // 交给传输层即视为已发出：此后放弃这个调用就需要 cancel
    pending.sent = true
    try {
      this.transport.send(frame).catch(() => this.failSend(pending))
    } catch {
      this.failSend(pending)
    }
    return pending
  }

  /** 等待超期：本地收敛为 timeout，并发一帧 cancel（规范 TO-2） */
  expire(pending: PendingHandle): void {
    this.finish(pending, { ok: false, error: new RpcCallError('timeout') })
    this.sendCancel(pending)
  }

  /** 放弃等待：本地收敛为 cancelled，并发一帧 cancel */
  abandon(pending: PendingHandle): void {
    this.finish(pending, { ok: false, error: new RpcCallError('cancelled') })
    this.sendCancel(pending)
  }

  /** 连接断开：全部在途调用收敛为 closed，不发 cancel（规范 LI-1） */
  disconnect(): void {
    for (const pending of [...this.byId.values()]) {
      this.finish(pending, { ok: false, error: new RpcCallError('closed') })
    }
  }

  /** 显式取消（规范 D1）：发取消意图，继续等待终态。
   * 返回 false 表示没有这个在途调用、它不带 raw、或 cancel 已经发过。 */
  cancel(raw: string): boolean {
    const pending = this.byRaw.get(raw)
    return pending ? this.sendCancel(pending) : false
  }

  /** 终态帧（Mode final 或无 Mode）的关联，优先级从高到低（规范 §2.4）。返回 false 表示未命中。 */
  onFinal(frame: Frame): boolean {
    const { routeId } = frame.header
    if (routeId !== undefined) {
      const pending = this.byRaw.get(routeId)
      if (pending) {
        this.finish(pending, interpret(pending, frame, 'raw'))
        return true
      }
      // 带 Route-Id 的终态只按 raw 关联（规范 M-11）：未命中不按 id 兜底。
      // 回包带着本端不认识的 Route-Id，说明关联已经出了问题（错投，或调用在本地
      // 收敛之后终态才到）；按 id 再关联会掩盖问题或把结果错配给别的调用。
      return false
    }

    const envelope = parseResponseEnvelope(frame.body)
    if (envelope && typeof envelope.id === 'string') {
      const pending = this.byId.get(envelope.id)
      if (pending) {
        this.finish(pending, interpret(pending, frame, 'id'))
        return true
      }
    }
    return false
  }

  /** progress 帧：流式调用交付事件，非流式调用忽略。返回 false 表示没有对应的在途调用。 */
  onProgress(frame: Frame): boolean {
    const { routeId } = frame.header
    if (routeId === undefined) return false
    const pending = this.byRaw.get(routeId)
    if (!pending) return false
    if (pending.progress) {
      pending.progress({
        raw: routeId,
        payload: frame.binary ? { body: frame.body, binary: frame.binary } : { body: frame.body },
        ext: frame.header.ext,
      })
    }
    return true
  }

  /** 恰好一次收敛：解除定时器、出表、通知等待方 */
  private finish(pending: PendingHandle, result: CallResult): void {
    if (pending.settled) return
    pending.settled = true
    if (pending.timer !== undefined) this.timers.clear(pending.timer)
    pending.timer = undefined
    this.byId.delete(pending.id)
    if (pending.raw !== null) this.byRaw.delete(pending.raw)
    else this.byIdOnly.delete(pending.id)
    pending.progress = undefined
    pending.settle(result)
  }

  /** 请求帧没能交给传输层：没有在途调用，不发 cancel */
  private failSend(pending: PendingHandle): void {
    this.finish(pending, { ok: false, error: new RpcCallError('notReady') })
  }

  /** 非阻塞发送（规范 CA-3）：失败只吞掉，cancel 是 fire-and-forget 意图帧 */
  private sendCancel(pending: PendingHandle): boolean {
    if (pending.raw === null || !pending.sent || pending.cancelSent) return false
    pending.cancelSent = true
    const frame: Frame = {
      header: { ext: [], target: pending.target, routeId: pending.raw, mode: 'cancel' },
      body: utf8Bytes(CANCEL_BODY),
    }
    try {
      this.transport.trySend(frame)
    } catch {
      // 意图帧没有重试义务
    }
    return true
  }
}
