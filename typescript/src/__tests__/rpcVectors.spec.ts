// 共享测试向量的 runner：三组向量全量跑在本包上。
//
// K 组直接经 FrameDecoder / encodeFrame；C / S 组经 RpcEndpoint——每条向量一个全新的端点、
// 一个假定时器时钟和一个假传输。向量格式见 test-tools/rpc-vectors/README.md。
//
// 向量文件以 JSON 静态 import 引入（与 passwordKdf 的 golden vector 同一做法：包内没有
// @types/node，读文件没有类型支撑；向量是纯测试资产，不进产物）。

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import codecDoc from '../../../test-tools/rpc-vectors/codec.json'
import callerDoc from '../../../test-tools/rpc-vectors/caller.json'
import responderDoc from '../../../test-tools/rpc-vectors/responder.json'
import {
  FrameDecoder,
  RespondError,
  RpcCallError,
  RpcEndpoint,
  SendError,
  encodeFrame,
  type CallRequest,
  type CallResult,
  type Frame,
  type FrameMode,
  type HeartbeatHandle,
  type IncomingRequest,
  type Payload,
  type ProgressEvent,
  type Transport,
} from '../index'

// ── 向量文件的松散类型 ──

type Json = null | boolean | number | string | Json[] | { [key: string]: Json }
type JsonRecord = Record<string, Json>

interface JsonVector {
  id: string
  title: string
  role: string
  access: string
  steps: { when: JsonRecord; then: Json[] }[]
}

interface VectorFile {
  schema: string
  group: string
  vectors: JsonVector[]
}

function asVectorFile(doc: unknown, group: string): VectorFile {
  const file = doc as VectorFile
  expect(file.schema).toBe('melon-rpc-vectors/1')
  expect(file.group).toBe(group)
  return file
}

const codecVectors = asVectorFile(codecDoc, 'codec')
const callerVectors = asVectorFile(callerDoc, 'caller')
const responderVectors = asVectorFile(responderDoc, 'responder')

// ── 基础工具 ──

const utf8 = new TextEncoder()
const lossyUtf8 = new TextDecoder('utf-8')

/** 期望值里的通配符：该字段取任意值（含不存在） */
const ANY = '*'

function bytesToB64(bytes: Uint8Array): string {
  let binary = ''
  const chunk = 0x8000
  for (let i = 0; i < bytes.length; i += chunk) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunk))
  }
  return btoa(binary)
}

function b64ToBytes(text: string): Uint8Array {
  const binary = atob(text)
  const out = new Uint8Array(binary.length)
  for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i)
  return out
}

function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, index) => deepEqual(item, b[index]))
  }
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) return false
  const left = a as JsonRecord
  const right = b as JsonRecord
  const keys = new Set([...Object.keys(left), ...Object.keys(right)])
  for (const key of keys) {
    if (!(key in left) || !(key in right) || !deepEqual(left[key], right[key])) return false
  }
  return true
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  return a.length === b.length && a.every((byte, index) => byte === b[index])
}

/** 本包的 lib 是 ES2020，没有 ErrorOptions；cause 手动挂 */
function wrapError(message: string, cause: unknown): Error {
  const error = new Error(message)
  ;(error as { cause?: unknown }).cause = cause
  return error
}

function bodyText(body: Uint8Array): string {
  return lossyUtf8.decode(body)
}

// ── 向量的帧与载荷表示 ──

/** 读一个头字段。入站帧里不允许出现 "*"。 */
function readStr(spec: JsonRecord, key: string, allowAny: boolean): string | undefined {
  const value = spec[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'string') throw new Error(`field ${key} must be a string, got ${JSON.stringify(value)}`)
  if (value === ANY && !allowAny) {
    throw new Error(`wildcard "*" is only allowed in expectations, found in ${key}`)
  }
  return value
}

function bodyBytes(spec: JsonRecord): Uint8Array {
  const body = spec.body
  if (typeof body === 'string') return utf8.encode(body)
  const json = spec.bodyJson
  return json === undefined ? new Uint8Array(0) : utf8.encode(JSON.stringify(json))
}

function binaryOf(spec: JsonRecord): Uint8Array | undefined {
  const value = spec.binaryB64
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'string') throw new Error('binaryB64 must be a string')
  return b64ToBytes(value)
}

function extOf(spec: JsonRecord): [string, string][] {
  const value = spec.ext
  if (value === undefined || value === null) return []
  if (!Array.isArray(value)) throw new Error('ext must be an array of [name, value]')
  return value.map((pair) => {
    if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== 'string' || typeof pair[1] !== 'string') {
      throw new Error('ext entries must be [name, value]')
    }
    return [pair[0], pair[1]]
  })
}

function payloadFrom(spec: JsonRecord): Payload {
  const binary = binaryOf(spec)
  return binary ? { body: bodyBytes(spec), binary } : { body: bodyBytes(spec) }
}

/** 入站帧：字段均为确定值 */
function frameFrom(spec: JsonRecord): Frame {
  const header: Frame['header'] = { ext: extOf(spec) }
  const target = readStr(spec, 'target', false)
  if (target !== undefined) header.target = target
  const source = readStr(spec, 'source', false)
  if (source !== undefined) header.source = source
  const routeId = readStr(spec, 'routeId', false)
  if (routeId !== undefined) header.routeId = routeId
  const mode = readStr(spec, 'mode', false)
  if (mode !== undefined) {
    if (!['notify', 'cancel', 'heartbeat', 'progress', 'final'].includes(mode)) {
      throw new Error(`unknown Mode in vector: ${mode}`)
    }
    header.mode = mode as FrameMode
  }
  const body = bodyBytes(spec)
  const binary = binaryOf(spec)
  return { header, body, binary }
}

// ── 期望的比较：未写的头必须不存在，"*" 表示任意 ──

/** 返回第一处不符的描述；全部符合返回 null */
function headerMismatch(actual: string | undefined, want: Json | undefined, name: string): string | null {
  if (want === undefined || want === null) {
    return actual === undefined ? null : `${name} must be absent, got ${JSON.stringify(actual)}`
  }
  if (want === ANY) return null
  if (typeof want !== 'string') return `${name} expectation must be a string, got ${JSON.stringify(want)}`
  return actual === want ? null : `${name}: expected ${JSON.stringify(want)}, got ${JSON.stringify(actual)}`
}

function binaryMatches(want: JsonRecord, binary: Uint8Array | undefined): boolean {
  const value = want.binaryB64
  if (value === undefined || value === null) return binary === undefined
  return binary !== undefined && typeof value === 'string' && bytesEqual(binary, b64ToBytes(value))
}

/** 比较 body / binary / ext。既没写 body 也没写 bodyJson 表示 body 必须为空。 */
function payloadMismatch(
  body: Uint8Array,
  binary: Uint8Array | undefined,
  ext: [string, string][],
  want: JsonRecord,
): string | null {
  if (want.body !== undefined && want.body !== null) {
    if (want.body !== ANY) {
      if (typeof want.body !== 'string') return 'body expectation must be a string'
      if (!bytesEqual(body, utf8.encode(want.body))) {
        return `body: expected ${JSON.stringify(want.body)}, got ${JSON.stringify(bodyText(body))}`
      }
    }
  } else if (want.bodyJson !== undefined && want.bodyJson !== null) {
    let parsed: unknown
    try {
      parsed = JSON.parse(bodyText(body))
    } catch {
      return `body is not JSON: ${JSON.stringify(bodyText(body))}`
    }
    if (!deepEqual(parsed, want.bodyJson)) {
      return `bodyJson: expected ${JSON.stringify(want.bodyJson)}, got ${JSON.stringify(parsed)}`
    }
  } else if (body.length > 0) {
    return `body must be empty, got ${body.length} bytes: ${JSON.stringify(bodyText(body))}`
  }

  if (!binaryMatches(want, binary)) {
    return `binary: expected ${JSON.stringify(want.binaryB64 ?? null)}, got ${binary ? bytesToB64(binary) : null}`
  }

  const wantExt = extOf(want)
  if (!deepEqual(ext, wantExt)) return `ext: expected ${JSON.stringify(wantExt)}, got ${JSON.stringify(ext)}`
  return null
}

function frameMismatch(actual: Frame, want: JsonRecord): string | null {
  const { header } = actual
  return (
    headerMismatch(header.target, want.target, 'Target') ??
    headerMismatch(header.source, want.source, 'Source') ??
    headerMismatch(header.routeId, want.routeId, 'Route-Id') ??
    headerMismatch(header.mode, want.mode, 'Mode') ??
    payloadMismatch(actual.body, actual.binary, header.ext, want)
  )
}

function frameText(frame: Frame): string {
  return `target=${JSON.stringify(frame.header.target)} source=${JSON.stringify(frame.header.source)} route_id=${JSON.stringify(frame.header.routeId)} mode=${frame.header.mode} body=${JSON.stringify(bodyText(frame.body))}`
}

// ── codec 组（K）──

type CodecOutput = { kind: 'decoded'; frame: Frame } | { kind: 'codecError'; message: string } | { kind: 'encoded'; bytes: Uint8Array }

function runCodecStep(when: JsonRecord, decoder: FrameDecoder): CodecOutput[] {
  const actions = Object.keys(when)
  if (actions.length !== 1) throw new Error(`\`when\` must contain exactly one action, got ${JSON.stringify(when)}`)
  const [action] = actions
  const arg = when[action]
  if (typeof arg !== 'object' || arg === null || Array.isArray(arg)) {
    throw new Error(`${action} needs an object argument`)
  }
  if (action === 'encode') return [{ kind: 'encoded', bytes: encodeFrame(frameFrom(arg)) }]
  if (action === 'feed') {
    if (typeof arg.bytesB64 !== 'string') throw new Error('feed needs a bytesB64 string')
    try {
      return decoder.push(b64ToBytes(arg.bytesB64)).map((frame) => ({ kind: 'decoded', frame }) as CodecOutput)
    } catch (error) {
      // 出错后缓冲不再可信；FrameDecoder 自己清空，下一步从空缓冲开始
      return [{ kind: 'codecError', message: error instanceof Error ? error.message : String(error) }]
    }
  }
  throw new Error(`codec vectors do not support action ${JSON.stringify(action)}`)
}

function checkCodecStep(got: CodecOutput[], then: Json[]): void {
  expect(got).toHaveLength(then.length)
  then.forEach((entry, index) => {
    const want = entry as JsonRecord
    const actual = got[index]
    if (want.decoded !== undefined) {
      expect(actual?.kind).toBe('decoded')
      const mismatch = actual?.kind === 'decoded' ? frameMismatch(actual.frame, want.decoded as JsonRecord) : 'not a frame'
      expect(mismatch, `output ${index}`).toBeNull()
    } else if (typeof want.codecError === 'string') {
      expect(actual?.kind).toBe('codecError')
      if (actual?.kind === 'codecError') expect(actual.message).toContain(want.codecError)
    } else if (typeof want.bytesB64 === 'string') {
      expect(actual?.kind).toBe('encoded')
      if (actual?.kind === 'encoded') expect(bytesToB64(actual.bytes)).toBe(want.bytesB64)
    } else {
      throw new Error(`unsupported expectation ${JSON.stringify(entry)}`)
    }
  })
}

// ── 端点组（C / S）：假传输 ──

class HarnessTransport implements Transport {
  readonly frames: Frame[] = []
  down = false

  send(frame: Frame): Promise<void> {
    if (this.down) return Promise.reject(new SendError('closed'))
    this.frames.push(frame)
    return Promise.resolve()
  }

  trySend(frame: Frame): void {
    if (this.down) throw new SendError('closed')
    this.frames.push(frame)
  }
}

/** access 为 host 的向量：出站帧的 Source 在出口写成 #host（等价 Rust 的 HostTransport） */
function withHostSource(inner: HarnessTransport): Transport {
  const mark = (frame: Frame): void => {
    frame.header.source = '#host'
  }
  return {
    send: (frame) => {
      mark(frame)
      return inner.send(frame)
    },
    trySend: (frame) => {
      mark(frame)
      inner.trySend(frame)
    },
  }
}

/** 实现暴露给 runner 的可观测事件 */
type Event =
  | { kind: 'settled'; raw: string | null; id: string; result: CallResult }
  | { kind: 'progress'; event: ProgressEvent }
  | {
      kind: 'request'
      routeId: string
      source: string | undefined
      id: unknown
      method: string
      params: unknown
      binary: Uint8Array | undefined
    }
  | {
      kind: 'notification'
      method: string
      params: unknown
      source: string | undefined
      binary: Uint8Array | undefined
    }
  | { kind: 'cancelRequested'; routeId: string }

type Call = { abandon(): void }

/** 让微任务跑干净：入站帧处理返回后，其它等待方都靠微任务推进 */
async function quiesce(): Promise<void> {
  for (let i = 0; i < 40; i++) await Promise.resolve()
}

class Harness {
  private readonly transport = new HarnessTransport()
  private readonly events: Event[] = []
  private readonly calls = new Map<string, Call>()
  /** 已放弃等待的调用：结果不再观测 */
  private readonly abandoned = new Set<string>()
  /** 先前交付、仍被持有的入站请求上下文 */
  private readonly requests = new Map<string, IncomingRequest>()
  private readonly heartbeats = new Map<string, HeartbeatHandle>()
  private readonly endpoint: RpcEndpoint

  constructor(access: string) {
    const transport = access === 'host' ? withHostSource(this.transport) : this.transport
    this.endpoint = new RpcEndpoint(transport)
  }

  private emit(event: Event): void {
    this.events.push(event)
  }

  private emitSettled(raw: string | null, id: string, result: CallResult): void {
    this.emit({ kind: 'settled', raw, id, result })
  }

  private request(routeId: string): IncomingRequest {
    const ctx = this.requests.get(routeId)
    if (!ctx) throw new Error(`no held incoming request for route ${JSON.stringify(routeId)}`)
    return ctx
  }

  /** `call` 的参数先解码成核心的入参；非字符串 id 在这一步就被拒绝 */
  private call(arg: JsonRecord): void {
    const raw = readStr(arg, 'raw', false) ?? null
    const idValue = arg.id
    if (typeof idValue !== 'string') {
      this.emitSettled(raw, String(idValue), {
        ok: false,
        error: new RpcCallError('invalidInput', { detail: 'id must be a string' }),
      })
      return
    }
    const request: CallRequest = {
      target: readStr(arg, 'target', false) ?? '',
      method: readStr(arg, 'method', false) ?? '',
      params: arg.params ?? null,
      id: idValue,
      raw,
      timeoutMs: typeof arg.timeoutMs === 'number' ? arg.timeoutMs : null,
      binary: binaryOf(arg),
    }
    const key = raw ?? idValue
    try {
      if (arg.stream === true) {
        const stream = this.endpoint.callStreaming(request)
        this.calls.set(key, stream)
        void this.pump(stream, raw, idValue, key)
      } else {
        const call = this.endpoint.callWith(request)
        this.calls.set(key, call)
        void call.promise.then(
          (output) => void this.emitIfWatched(key, raw, idValue, { ok: true, output }),
          (error: RpcCallError) => void this.emitIfWatched(key, raw, idValue, { ok: false, error }),
        )
      }
    } catch (error) {
      // 本地校验或登记失败：核心同步抛出，调用就此收敛
      if (!(error instanceof RpcCallError)) throw error
      this.emitSettled(raw, idValue, { ok: false, error })
    }
  }

  /** 放弃等待之后，这个调用的结果不再观测（README §3 的 abandon 语义） */
  private emitIfWatched(key: string, raw: string | null, id: string, result: CallResult): void {
    if (!this.abandoned.has(key)) this.emitSettled(raw, id, result)
  }

  private async pump(
    stream: ReturnType<RpcEndpoint['callStreaming']>,
    raw: string | null,
    id: string,
    key: string,
  ): Promise<void> {
    for (;;) {
      const event = await stream.next()
      if (event === null) return
      if (event.kind === 'progress') {
        if (!this.abandoned.has(key)) this.emit({ kind: 'progress', event: event.event })
      } else {
        this.emitIfWatched(key, raw, id, event.result)
      }
    }
  }

  private async recv(spec: JsonRecord): Promise<void> {
    const inbound = await this.endpoint.onFrame(frameFrom(spec))
    switch (inbound.kind) {
      case 'request': {
        const ctx = inbound.request
        this.emit({
          kind: 'request',
          routeId: ctx.routeId,
          source: ctx.source,
          id: ctx.id,
          method: ctx.method,
          params: ctx.params,
          binary: ctx.binary,
        })
        this.requests.set(ctx.routeId, ctx)
        return
      }
      case 'notification':
        this.emit({
          kind: 'notification',
          method: inbound.notification.method,
          params: inbound.notification.params,
          source: inbound.notification.source,
          binary: inbound.notification.payload.binary,
        })
        return
      // 默认适配层对未命中帧一律丢弃，所以它不产生输出
      case 'cancelRequested':
        this.emit({ kind: 'cancelRequested', routeId: inbound.routeId })
        return
      default:
        return
    }
  }

  private async step(when: JsonRecord): Promise<void> {
    const actions = Object.keys(when)
    if (actions.length !== 1) throw new Error(`\`when\` must contain exactly one action, got ${JSON.stringify(when)}`)
    const [action] = actions
    const arg = when[action]
    const record = typeof arg === 'object' && arg !== null && !Array.isArray(arg) ? (arg as JsonRecord) : {}
    const field = (name: string): string => {
      const value = readStr(record, name, false)
      if (value === undefined) throw new Error(`${action} needs ${name}`)
      return value
    }

    switch (action) {
      case 'call':
        this.call(record)
        return
      case 'notify':
        await this.endpoint.notify(field('target'), field('method'), record.params ?? null, binaryOf(record))
        return
      case 'cancel':
        this.endpoint.cancel(field('raw'))
        return
      case 'abandon': {
        const call = this.calls.get(field('raw'))
        if (!call) throw new Error(`no in-flight call keyed ${JSON.stringify(record.raw)}`)
        this.abandoned.add(record.raw as string)
        call.abandon()
        return
      }
      case 'recv':
        await this.recv(record)
        return
      case 'waitMs': {
        if (typeof arg !== 'number') throw new Error('waitMs needs a number')
        await vi.advanceTimersByTimeAsync(arg)
        return
      }
      case 'disconnect':
        this.endpoint.onDisconnected()
        return
      case 'transportDown':
        this.transport.down = true
        return
      case 'transportUp':
        this.transport.down = false
        return
      case 'respond': {
        const ctx = this.request(field('routeId'))
        const binary = binaryOf(record)
        const error = record.error
        let outcome: Promise<void>
        if (error !== undefined && error !== null) {
          if (typeof error !== 'object' || Array.isArray(error)) throw new Error('respond error must be an object')
          const { code, message } = error as { code: Json; message: Json }
          if (typeof code !== 'number' || typeof message !== 'string') {
            throw new Error('respond error needs a numeric code and a string message')
          }
          outcome = ctx.respondError(code, message, error.data ?? undefined)
        } else {
          outcome = ctx.respond(record.result ?? null, binary)
        }
        // 第二次 final 被拦截是向量刻意构造的情形（规范 RE-2）；其它失败才算错
        await outcome.catch((sendError: unknown) => {
          if (!(sendError instanceof RespondError && sendError.reason === 'alreadyFinal')) throw sendError
        })
        return
      }
      case 'respondRaw': {
        const routeId = field('routeId')
        const ctx = this.requests.get(routeId)
        const payload = payloadFrom(record)
        const outcome = ctx ? ctx.respondPayload(payload) : this.endpoint.respondRaw(routeId, payload)
        await outcome.catch((sendError: unknown) => {
          if (!(sendError instanceof RespondError && sendError.reason === 'alreadyFinal')) throw sendError
        })
        return
      }
      case 'progress': {
        const routeId = field('routeId')
        const ctx = this.requests.get(routeId)
        const payload = payloadFrom(record)
        const ext = extOf(record)
        await (ctx ? ctx.progress(payload, ext) : this.endpoint.progressRaw(routeId, payload, ext))
        return
      }
      case 'heartbeatStart':
        this.heartbeats.set(field('routeId'), this.request(field('routeId')).heartbeat())
        return
      case 'heartbeatStop': {
        const handle = this.heartbeats.get(field('routeId'))
        if (!handle) throw new Error(`no heartbeat for route ${JSON.stringify(record.routeId)}`)
        handle.stop()
        this.heartbeats.delete(record.routeId as string)
        return
      }
      case 'drop': {
        const routeId = field('routeId')
        this.request(routeId).release()
        this.requests.delete(routeId)
        return
      }
      default:
        throw new Error(`endpoint vectors do not support action ${JSON.stringify(action)}`)
    }
  }

  /** 取走上一步以来的出站帧与事件 */
  private drainFrames(): Frame[] {
    return this.transport.frames.splice(0)
  }

  private drainEvents(): Event[] {
    return this.events.splice(0)
  }

  async run(step: { when: JsonRecord; then: Json[] }): Promise<void> {
    await this.step(step.when)
    await quiesce()
    const frames = this.drainFrames()
    const events = this.drainEvents()
    checkStep(frames, events, step.then)
  }
}

/** 单条期望能否由这个事件满足 */
function eventMatches(event: Event, want: JsonRecord): boolean {
  if (want.settled !== undefined) {
    if (event.kind !== 'settled') return false
    const settled = want.settled as JsonRecord
    const wantRaw = readStr(settled, 'raw', false)
    if (wantRaw !== undefined && event.raw !== wantRaw) return false
    const wantId = readStr(settled, 'id', false)
    if (wantId !== undefined && event.id !== wantId) return false
    const outcome = settled.outcome
    if (typeof outcome !== 'string') throw new Error('settled needs an outcome')
    const { result } = event
    if (result.ok) {
      if (outcome !== 'ok') return false
      if (settled.result !== undefined && !deepEqual(result.output.result, settled.result)) return false
      return binaryMatches(settled, result.output.binary)
    }
    const { error } = result
    if (error.kind === 'rpcError') {
      return (
        outcome === 'rpcError' &&
        (settled.code === undefined || settled.code === error.code) &&
        (settled.message === undefined || settled.message === error.message) &&
        (settled.data === undefined || deepEqual(settled.data, error.data))
      )
    }
    return error.kind === outcome
  }
  if (want.progress !== undefined) {
    if (event.kind !== 'progress') return false
    const progress = want.progress as JsonRecord
    const wantRaw = readStr(progress, 'raw', false)
    if (wantRaw !== undefined && event.event.raw !== wantRaw) return false
    return payloadMismatch(event.event.payload.body, event.event.payload.binary, event.event.ext, progress) === null
  }
  if (want.request !== undefined) {
    if (event.kind !== 'request') return false
    const request = want.request as JsonRecord
    return (
      request.routeId === event.routeId &&
      (request.source === undefined || request.source === event.source) &&
      (request.id === undefined || deepEqual(request.id, event.id)) &&
      request.method === event.method &&
      (request.params === undefined || deepEqual(request.params, event.params)) &&
      binaryMatches(request, event.binary)
    )
  }
  if (want.notification !== undefined) {
    if (event.kind !== 'notification') return false
    const notification = want.notification as JsonRecord
    return (
      notification.method === event.method &&
      (notification.params === undefined || deepEqual(notification.params, event.params)) &&
      (notification.source === undefined || notification.source === event.source) &&
      binaryMatches(notification, event.binary)
    )
  }
  if (want.cancelRequested !== undefined) {
    return event.kind === 'cancelRequested' && (want.cancelRequested as JsonRecord).routeId === event.routeId
  }
  throw new Error(`unsupported expectation ${JSON.stringify(want)}`)
}

function describeEvent(event: Event): string {
  switch (event.kind) {
    case 'settled': {
      const outcome = event.result.ok ? 'ok' : event.result.error.kind
      return `settled raw=${JSON.stringify(event.raw)} id=${JSON.stringify(event.id)} ${outcome}`
    }
    case 'progress':
      return `progress raw=${JSON.stringify(event.event.raw)}`
    case 'request':
      return `request ${JSON.stringify(event.routeId)} ${event.method}`
    case 'notification':
      return `notification ${event.method}`
    case 'cancelRequested':
      return `cancelRequested ${JSON.stringify(event.routeId)}`
  }
}

/** 同一步内 `tx` 之间保序，其它输出与 `tx` 之间不比序 */
function checkStep(frames: Frame[], events: Event[], then: Json[]): void {
  let frameIndex = 0
  const used = new Set<number>()
  for (const entry of then) {
    const want = entry as JsonRecord
    if (want.tx !== undefined) {
      const frameSpec = want.tx as JsonRecord
      const actual = frames[frameIndex]
      if (!actual) throw new Error(`missing tx frame ${JSON.stringify(frameSpec)}`)
      const mismatch = frameMismatch(actual, frameSpec)
      if (mismatch) throw new Error(`tx frame ${mismatch}; actual ${frameText(actual)}`)
      frameIndex++
    } else {
      let hit = false
      for (let index = 0; index < events.length; index++) {
        if (used.has(index)) continue
        if (eventMatches(events[index], want)) {
          used.add(index)
          hit = true
          break
        }
      }
      if (!hit) {
        const seen = events.map(describeEvent).join(' | ')
        throw new Error(`no event satisfies ${JSON.stringify(entry)}; events seen: ${seen || '(none)'}`)
      }
    }
  }
  if (frameIndex !== frames.length) {
    const extra = frames.slice(frameIndex).map(frameText).join(' ; ')
    throw new Error(`unexpected tx frames: ${extra}`)
  }
  const unused = events.find((_, index) => !used.has(index))
  if (unused) throw new Error(`unexpected event ${describeEvent(unused)}`)
}

// ── 用例 ──

describe('共享向量 · codec（K）', () => {
  it.each(codecVectors.vectors.map((vector) => [vector.id, vector.title, vector] as const))(
    '%s %s',
    (_id, _title, vector) => {
      const decoder = new FrameDecoder()
      for (const [index, step] of vector.steps.entries()) {
        const then = step.then
        try {
          checkCodecStep(runCodecStep(step.when, decoder), then)
        } catch (error) {
          throw wrapError(`step ${index + 1}: ${error instanceof Error ? error.message : String(error)}`, error)
        }
      }
    },
  )
})

describe('共享向量 · caller（C）', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  it.each(callerVectors.vectors.map((vector) => [vector.id, vector.title, vector] as const))(
    '%s %s',
    async (_id, _title, vector) => {
      const harness = new Harness(vector.access)
      for (const [index, step] of vector.steps.entries()) {
        try {
          await harness.run(step)
        } catch (error) {
          throw wrapError(`step ${index + 1}: ${error instanceof Error ? error.message : String(error)}`, error)
        }
      }
    },
  )
})

describe('共享向量 · responder（S）', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  it.each(responderVectors.vectors.map((vector) => [vector.id, vector.title, vector] as const))(
    '%s %s',
    async (_id, _title, vector) => {
      const harness = new Harness(vector.access)
      for (const [index, step] of vector.steps.entries()) {
        try {
          await harness.run(step)
        } catch (error) {
          throw wrapError(`step ${index + 1}: ${error instanceof Error ? error.message : String(error)}`, error)
        }
      }
    },
  )
})
