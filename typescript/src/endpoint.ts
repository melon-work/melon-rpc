// 端点：把调用侧与响应侧接在一起，并做入站分诊（规范 §2.4）。
//
// 一个端点就是接入 Router 的一个通信主体。核心零 IO：出站帧经 Transport，
// 入站帧由适配层调用 onFrame。一个端点同时具备调用侧与响应侧。

import { Caller, PROGRESS_CAPACITY, type PendingHandle, type CallRequest, type Timers } from './caller'
import { RpcCallError } from './errors'
import {
  INVALID_REQUEST,
  PARSE_ERROR,
  parseIncoming,
  parseResponseEnvelope,
  serializeError,
  serializeNotification,
} from './jsonrpc'
import {
  HEARTBEAT_INTERVAL_MS,
  IncomingRequest,
  Responder,
  type IncomingNotification,
} from './responder'
import { responseFrame, type Transport } from './transport'
import {
  frameFromPayload,
  payloadOf,
  type CallOutput,
  type CallResult,
  type Frame,
  type Payload,
  type ProgressEvent,
  type StreamEvent,
} from './types'

/** 端点配置。核心不内置缺省超时（规范 TO-1）：由接入适配层按 D4 设置。 */
export interface RpcConfig {
  /** request() 给普通调用的缺省超时（毫秒）；null 或 undefined 表示不限时 */
  defaultCallTimeoutMs?: number | null
  /** 响应侧心跳间隔（毫秒），缺省 30000（规范 RE-7） */
  heartbeatIntervalMs?: number
  /** raw Route-Id 生成器，必须产出不含 `:` 的唯一值（规范 ID-3、ID-4） */
  generateRawId?: () => string
  /** JSON-RPC id 生成器，必须产出唯一的字符串（规范 ID-5） */
  generateJsonRpcId?: () => string
  /** 时间与定时器来源，缺省用全局的；测试可以换成假定时器 */
  now?: () => number
  timers?: Timers
}

const defaultTimers: Timers = {
  set: (callback, ms) => setTimeout(callback, ms),
  clear: (handle) => clearTimeout(handle as ReturnType<typeof setTimeout>),
}

function randomId(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID()
  }
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`
}

/** 入站帧经分诊后交给适配层的结果 */
export type Inbound =
  /** 帧已被处理：投递给了某个在途调用，或按规则被忽略 */
  | { kind: 'consumed' }
  /** 入站请求：业务处理完后必须回复恰好一次 */
  | { kind: 'request'; request: IncomingRequest }
  /** 入站通知：不得回复 */
  | { kind: 'notification'; notification: IncomingNotification }
  /** 针对在途入站请求的 cancel 意图，携带它的 Route-Id（规范 RE-5） */
  | { kind: 'cancelRequested'; routeId: string }
  /** 未命中任何在途调用、也不是可交付的入站消息。适配层决定丢弃还是透传（规范 §4 的未命中帧出口） */
  | { kind: 'unmatched'; frame: Frame }

export interface CallOptions {
  /** 中止信号：触发即放弃等待，等价于 Rust 侧 drop future */
  signal?: AbortSignal
}

/** 普通调用的句柄 */
export interface PendingCall {
  readonly raw: string | null
  readonly id: string
  readonly promise: Promise<CallOutput>
  /** 显式取消（规范 D1）：发取消意图，继续等终态。返回 false 表示没有发出去 */
  cancel(): boolean
  /** 放弃等待：本地收敛为 cancelled，并发一帧 cancel */
  abandon(): void
}

/** 流式调用：经 next() 依次取 progress 与终态（规范 §2.9） */
export class CallStream {
  private readonly queue: ProgressEvent[] = []
  private final: CallResult | undefined
  private closed = false
  private waiter: (() => void) | undefined
  private handle: PendingHandle | undefined

  constructor(private readonly caller: Caller) {}

  /** 调用方自带的 raw；无 raw 兼容路径下为 null */
  get raw(): string | null {
    return this.handle?.raw ?? null
  }

  get id(): string {
    return this.handle?.id ?? ''
  }

  /** 取下一个事件；终态之后再调用返回 null */
  async next(): Promise<StreamEvent | null> {
    for (;;) {
      const event = this.queue.shift()
      if (event) return { kind: 'progress', event }
      if (this.final !== undefined) {
        const result = this.final
        this.final = undefined
        this.closed = true
        return { kind: 'final', result }
      }
      if (this.closed) return null
      await new Promise<void>((resolve) => {
        this.waiter = resolve
      })
    }
  }

  /** 显式取消（规范 D1）：发取消意图，继续等终态 */
  cancel(): boolean {
    const { raw } = this
    return raw !== null && this.handle !== undefined ? this.caller.cancel(raw) : false
  }

  /** 放弃等待：本地收敛为 cancelled，并发一帧 cancel；此后 next() 返回 cancelled 终态 */
  abandon(): void {
    if (this.handle) this.caller.abandon(this.handle)
  }

  /**
   * 迭代期间离开（break / throw / return）而终态尚未交付，等价于 Rust 侧 drop 掉流：放弃等待。
   * 终态已交付、或迭代已自然结束，则不动。
   */
  async *[Symbol.asyncIterator](): AsyncGenerator<StreamEvent> {
    try {
      for (;;) {
        const event = await this.next()
        if (event === null) return
        yield event
      }
    } finally {
      if (!this.closed) this.abandon()
    }
  }

  /** 仅供端点在发起调用后绑定句柄 */
  attach(handle: PendingHandle): void {
    this.handle = handle
  }

  /** 仅供调用侧投递 progress；队列满时丢弃（规范 M-8） */
  push(event: ProgressEvent): void {
    if (this.closed) return
    if (this.queue.length < PROGRESS_CAPACITY) this.queue.push(event)
    this.wake()
  }

  /** 仅供调用侧投递终态 */
  finish(result: CallResult): void {
    if (this.closed || this.final !== undefined) return
    this.final = result
    this.wake()
  }

  private wake(): void {
    const waiter = this.waiter
    this.waiter = undefined
    waiter?.()
  }
}

/** 一个端点同时具备调用侧与响应侧 */
export class RpcEndpoint {
  private readonly caller: Caller
  private readonly responder: Responder
  private readonly defaultCallTimeoutMs: number | null
  private readonly generateRawId: () => string
  private readonly generateJsonRpcId: () => string

  constructor(
    private readonly transport: Transport,
    config: RpcConfig = {},
  ) {
    const timers = config.timers ?? defaultTimers
    const now = config.now ?? (() => Date.now())
    this.caller = new Caller(transport, timers)
    this.responder = new Responder(
      transport,
      config.heartbeatIntervalMs ?? HEARTBEAT_INTERVAL_MS,
      timers,
      now,
    )
    this.defaultCallTimeoutMs = config.defaultCallTimeoutMs ?? null
    this.generateRawId = config.generateRawId ?? randomId
    this.generateJsonRpcId = config.generateJsonRpcId ?? randomId
  }

  // ── 调用侧 ──

  /** 构造一个调用请求：带缺省超时，自动生成字符串 id 与 raw（规范 ID-1、ID-5） */
  request(target: string, method: string, params?: unknown): CallRequest {
    return {
      target,
      method,
      params,
      id: this.generateJsonRpcId(),
      raw: this.generateRawId(),
      timeoutMs: this.defaultCallTimeoutMs,
    }
  }

  /** 普通调用的便利入口：等终态，忽略 progress（规范 §2.9 的最小实现） */
  async call(target: string, method: string, params?: unknown, options?: CallOptions): Promise<CallOutput> {
    return this.callWith(this.request(target, method, params), options).promise
  }

  /** 普通调用。本地校验或登记失败（invalidInput、rawConflict）同步抛出。 */
  callWith(request: CallRequest, options: CallOptions = {}): PendingCall {
    const { signal } = options
    let resolve!: (output: CallOutput) => void
    let reject!: (error: RpcCallError) => void
    const promise = new Promise<CallOutput>((res, rej) => {
      resolve = res
      reject = rej
    })
    // abandon 会让没人 await 的 promise 被拒绝：挂一个空 catch，避免未处理的拒绝
    promise.catch(() => {})

    let handle: PendingHandle | undefined
    const onAbort = () => {
      if (handle) this.caller.abandon(handle)
    }
    const attached = this.caller.start(request, (result) => {
      signal?.removeEventListener('abort', onAbort)
      if (result.ok) resolve(result.output)
      else reject(result.error)
    })
    handle = attached
    // 已经收敛的调用（传输层同步拒绝）不需要再监听
    if (signal && !attached.settled) {
      if (signal.aborted) onAbort()
      else signal.addEventListener('abort', onAbort)
    }
    return {
      raw: attached.raw,
      id: attached.id,
      promise,
      cancel: () => (attached.raw !== null ? this.caller.cancel(attached.raw) : false),
      abandon: onAbort,
    }
  }

  /** 流式调用。本地校验或登记失败（invalidInput、rawConflict）同步抛出。 */
  callStreaming(request: CallRequest, options: CallOptions = {}): CallStream {
    const stream = new CallStream(this.caller)
    const { signal } = options
    let handle: PendingHandle | undefined
    const onAbort = () => {
      if (handle) this.caller.abandon(handle)
    }
    const started = this.caller.start(
      request,
      (result) => {
        signal?.removeEventListener('abort', onAbort)
        stream.finish(result)
      },
      (event) => stream.push(event),
    )
    handle = started
    stream.attach(started)
    if (signal && !started.settled) {
      if (signal.aborted) onAbort()
      else signal.addEventListener('abort', onAbort)
    }
    return stream
  }

  /** 显式取消一个在途调用：发取消意图，继续等终态（规范 D1）。 */
  cancel(raw: string): boolean {
    return this.caller.cancel(raw)
  }

  /** 发通知：`Mode: notify`、无 id、不登记 pending（规范 NO-1）。binary 独立保留。 */
  async notify(
    target: string,
    method: string,
    params?: unknown,
    binary?: Uint8Array,
  ): Promise<void> {
    const body = serializeNotification(method, params ?? null)
    await this.sendFrame(frameFromPayload({ target, mode: 'notify' }, { body, binary }))
  }

  /** 发通知，载荷任意 */
  async notifyPayload(target: string, payload: Payload): Promise<void> {
    await this.sendFrame(frameFromPayload({ target, mode: 'notify' }, payload))
  }

  // ── 响应侧的原始帧接口：不做 JSON-RPC 校验，也不做终态恰好一次的记账 ──

  /** 以任意载荷回 final（规范 RE-3 的原始帧接口） */
  async respondRaw(routeId: string, payload: Payload): Promise<void> {
    await this.sendFrame(responseFrame(routeId, payload.body, payload.binary, 'final', []))
  }

  /** 以任意载荷发 progress */
  async progressRaw(routeId: string, payload: Payload, ext: [string, string][] = []): Promise<void> {
    await this.sendFrame(responseFrame(routeId, payload.body, payload.binary, 'progress', ext))
  }

  /** 原样发送一帧：隧道类的帧级转发用 */
  async sendFrame(frame: Frame): Promise<void> {
    await this.transport.send(frame)
  }

  // ── 入站 ──

  /** 入站分诊。Mode 先于 body（规范 M-1）。 */
  async onFrame(frame: Frame): Promise<Inbound> {
    const { mode } = frame.header
    switch (mode) {
      // Router 不回投 heartbeat；经 Router 仍到达的是异常帧，忽略
      case 'heartbeat':
        return { kind: 'consumed' }
      case 'cancel': {
        const { routeId } = frame.header
        return routeId !== undefined && this.responder.onCancel(routeId)
          ? { kind: 'cancelRequested', routeId }
          : { kind: 'unmatched', frame }
      }
      case 'progress':
        return this.caller.onProgress(frame) ? { kind: 'consumed' } : { kind: 'unmatched', frame }
      case 'notify': {
        const incoming = parseIncoming(frame.body)
        // 通知型入站不回复，即使不合法或带着 id（规范 RE-4、RE-10.3）
        return incoming.kind === 'notification' ? this.notification(frame, incoming) : { kind: 'consumed' }
      }
      // final 或无 Mode：先尝试关联在途调用
      case 'final':
      case undefined: {
        if (this.caller.onFinal(frame)) return { kind: 'consumed' }
        // 显式 final 绝不按 body 重新分类为入站请求或通知（规范 A2、M-5）
        if (mode === 'final') return { kind: 'unmatched', frame }
        return this.deliverInbound(frame)
      }
    }
  }

  /** 无 Mode 且未命中的帧才可能是入站请求或通知（规范 §2.4 的 deliver_inbound） */
  private async deliverInbound(frame: Frame): Promise<Inbound> {
    const { routeId, source } = frame.header
    if (routeId === undefined) return { kind: 'unmatched', frame }
    // 迟到或错投的回包：它的 body 是 Response，不是发给本端的入站消息——不回复，
    // 交给适配层（规范 M-11）
    if (parseResponseEnvelope(frame.body)) return { kind: 'unmatched', frame }
    const incoming = parseIncoming(frame.body)
    switch (incoming.kind) {
      case 'request':
        return {
          kind: 'request',
          request: IncomingRequest.open(
            this.responder,
            routeId,
            incoming.id,
            incoming.method,
            incoming.params,
            source,
            payloadOf(frame),
          ),
        }
      // 无 Mode 的通知形态：发送方未带 notify 模式的过渡形态（规范 I3）
      case 'notification':
        return this.notification(frame, incoming)
      // 通知形态即使非法也不回复，记录后丢弃
      case 'invalidNotification':
        return { kind: 'consumed' }
      case 'notJson':
        await this.replyProtocolError(routeId, PARSE_ERROR, 'parse error')
        return { kind: 'consumed' }
      case 'invalidRequest':
        await this.replyProtocolError(routeId, INVALID_REQUEST, 'invalid request')
        return { kind: 'consumed' }
    }
  }

  private notification(
    frame: Frame,
    incoming: { method: string; params: unknown },
  ): Inbound {
    return {
      kind: 'notification',
      notification: {
        method: incoming.method,
        params: incoming.params,
        source: frame.header.source,
        payload: payloadOf(frame),
      },
    }
  }

  /** 响应侧便利层生成的协议错误：`id: null` 的 final（规范 RE-10）。它是 O4，不是 Router 的 I7 / I8。 */
  private async replyProtocolError(routeId: string, code: number, message: string): Promise<void> {
    try {
      await this.sendFrame(responseFrame(routeId, serializeError(null, code, message), undefined, 'final', []))
    } catch {
      // 回错失败没有重试义务
    }
  }

  /** 连接断开或关闭：全部在途调用收敛为 closed，不发 cancel（规范 LI-1） */
  onDisconnected(): void {
    this.caller.disconnect()
  }
}
