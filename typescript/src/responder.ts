// 响应侧状态机（规范 §3）：入站请求上下文、终态恰好一次、cancel 信号、心跳。

import { RespondError } from './errors'
import type { Timers } from './caller'
import { serializeError, serializeResult, utf8Bytes } from './jsonrpc'
import { responseFrame, type Transport } from './transport'
import type { Frame, JsonId, Payload } from './types'

/** 心跳间隔缺省值（规范 RE-7） */
export const HEARTBEAT_INTERVAL_MS = 30_000

/** 心跳句柄：stop() 即停。终态已发、上下文被释放、出站通道关闭时，心跳也会自己结束 */
export interface HeartbeatHandle {
  stop(): void
}

/** 一个入站请求在框架侧的状态。业务持有的上下文、cancel 查表与心跳计时共享它 */
interface RequestSlot {
  routeId: string
  /** final 已发出 */
  done: boolean
  /** 收到过 cancel 意图 */
  cancelled: boolean
  /** 业务已释放上下文 */
  released: boolean
  /** 等待 cancel 信号的回调 */
  waiters: Array<() => void>
  /** 该 Route-Id 上一次出站帧的时刻；心跳据此重新计时 */
  lastSent: number
  heartbeatActive: boolean
  heartbeatTimer: unknown
}

/** 入站通知：无 id，不得回复（规范 RE-4） */
export interface IncomingNotification {
  readonly method: string
  readonly params: unknown
  readonly source: string | undefined
  readonly payload: Payload
}

export class Responder {
  /** 在途请求：cancel 帧按 Route-Id 查到这里。终态或释放后出表 */
  private readonly inflight = new Map<string, RequestSlot>()

  constructor(
    private readonly transport: Transport,
    private readonly heartbeatIntervalMs: number,
    private readonly timers: Timers,
    private readonly now: () => number,
  ) {}

  /** 登记一个即将交付业务的入站请求 */
  open(routeId: string): RequestSlot {
    const slot: RequestSlot = {
      routeId,
      done: false,
      cancelled: false,
      released: false,
      waiters: [],
      lastSent: this.now(),
      heartbeatActive: false,
      heartbeatTimer: undefined,
    }
    this.inflight.set(routeId, slot)
    return slot
  }

  /** 请求结束（终态已发，或上下文被释放）后出表 */
  forget(slot: RequestSlot): void {
    if (this.inflight.get(slot.routeId) === slot) this.inflight.delete(slot.routeId)
  }

  /** 收到 cancel 意图帧（规范 RE-5）。返回 false：没有这个在途请求，或它已终态。 */
  onCancel(routeId: string): boolean {
    const slot = this.inflight.get(routeId)
    if (!slot) return false
    slot.cancelled = true
    this.notifyDone(slot)
    return true
  }

  send(frame: Frame): Promise<void> {
    return this.transport.send(frame)
  }

  clock(): number {
    return this.now()
  }

  /** 心跳与请求的真实生命周期绑定（规范 RE-7）：每隔一个间隔内没有为这个请求发出任何帧，才发一帧 */
  startHeartbeat(slot: RequestSlot): HeartbeatHandle {
    slot.heartbeatActive = true
    this.armHeartbeat(slot)
    return {
      stop: () => {
        slot.heartbeatActive = false
        this.stopHeartbeat(slot)
      },
    }
  }

  stopHeartbeat(slot: RequestSlot): void {
    slot.heartbeatActive = false
    if (slot.heartbeatTimer !== undefined) {
      this.timers.clear(slot.heartbeatTimer)
      slot.heartbeatTimer = undefined
    }
  }

  private armHeartbeat(slot: RequestSlot): void {
    // 上下文已释放、终态已发、或句柄已停：结束
    if (!slot.heartbeatActive || slot.done || slot.released) return
    const delay = Math.max(0, slot.lastSent + this.heartbeatIntervalMs - this.now())
    slot.heartbeatTimer = this.timers.set(() => {
      slot.heartbeatTimer = undefined
      void this.heartbeatTick(slot)
    }, delay)
  }

  private async heartbeatTick(slot: RequestSlot): Promise<void> {
    if (!slot.heartbeatActive || slot.done || slot.released) return
    if (this.now() < slot.lastSent + this.heartbeatIntervalMs) {
      this.armHeartbeat(slot) // 等待期间发过别的帧，重新计时
      return
    }
    try {
      await this.transport.send(responseFrame(slot.routeId, utf8Bytes('{}'), undefined, 'heartbeat', []))
    } catch {
      return // 出站通道关闭
    }
    slot.lastSent = this.now()
    this.armHeartbeat(slot)
  }

  /** 让等待 cancel 信号的回调返回：cancel 到达、终态已发、或上下文被释放时调用 */
  notifyDone(slot: RequestSlot): void {
    const waiters = slot.waiters
    slot.waiters = []
    for (const waiter of waiters) waiter()
  }
}

/** 入站请求的上下文：业务处理完后必须回复恰好一次。
 *
 * 上下文用完要调用 release()（等价于「移出任务表」）：此后它从 cancel 查表里出表，心跳随之停止。
 */
export class IncomingRequest {
  private constructor(
    private readonly responder: Responder,
    private readonly slot: RequestSlot,
    readonly id: JsonId,
    readonly method: string,
    readonly params: unknown,
    readonly source: string | undefined,
    readonly payload: Payload,
  ) {}

  static open(
    responder: Responder,
    routeId: string,
    id: JsonId,
    method: string,
    params: unknown,
    source: string | undefined,
    payload: Payload,
  ): IncomingRequest {
    return new IncomingRequest(responder, responder.open(routeId), id, method, params, source, payload)
  }

  /** Router 的组装 id，响应时原样回带。对本 SDK 不透明（规范 RE-1） */
  get routeId(): string {
    return this.slot.routeId
  }

  /** 帧尾裸数据，与 body 相互独立 */
  get binary(): Uint8Array | undefined {
    return this.payload.binary
  }

  /** 是否收到过 cancel 意图（规范 RE-5） */
  isCancelled(): boolean {
    return this.slot.cancelled
  }

  /** 等到 cancel 意图到达；已收到则立即返回。终态或释放后也会返回，不会一直挂起。 */
  cancelled(): Promise<void> {
    if (this.slot.cancelled) return Promise.resolve()
    return new Promise((resolve) => {
      this.slot.waiters.push(resolve)
    })
  }

  /** 回复成功结果（JSON-RPC final），binary 独立交付（规范 §1.4） */
  async respond(result: unknown, binary?: Uint8Array): Promise<void> {
    await this.finish(serializeResult(this.id, result), binary)
  }

  /** 回复错误（JSON-RPC final） */
  async respondError(code: number, message: string, data?: unknown): Promise<void> {
    await this.finish(serializeError(this.id, code, message, data), undefined)
  }

  /** 以原始帧接口回 final：载荷任意，可为空（规范 RE-3） */
  async respondPayload(payload: Payload): Promise<void> {
    await this.finish(payload.body, payload.binary)
  }

  /** 发一帧 progress：载荷任意，同样给路由续期（规范 RE-8） */
  async progress(payload: Payload, ext: [string, string][] = []): Promise<void> {
    await this.responder.send(responseFrame(this.slot.routeId, payload.body, payload.binary, 'progress', ext))
    this.slot.lastSent = this.responder.clock()
  }

  /** 启动心跳；句柄 stop() 即停 */
  heartbeat(): HeartbeatHandle {
    return this.responder.startHeartbeat(this.slot)
  }

  /** 业务释放这个请求而不回复：出 cancel 查表，心跳停止 */
  release(): void {
    if (this.slot.released) return
    this.slot.released = true
    this.responder.forget(this.slot)
    this.responder.stopHeartbeat(this.slot)
    this.responder.notifyDone(this.slot)
  }

  /** 终态恰好一次：第二帧在这里被拦截（规范 RE-2） */
  private async finish(body: Uint8Array, binary: Uint8Array | undefined): Promise<void> {
    if (this.slot.done) throw new RespondError('alreadyFinal')
    this.slot.done = true
    this.responder.forget(this.slot)
    this.responder.stopHeartbeat(this.slot)
    this.responder.notifyDone(this.slot)
    try {
      await this.responder.send(responseFrame(this.slot.routeId, body, binary, 'final', []))
    } catch (cause) {
      throw new RespondError('send', cause)
    }
  }
}
