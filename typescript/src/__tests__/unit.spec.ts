// 核心行为的单元测试：补向量没有覆盖的部分——终态记账的返回值、取消信号、放弃等待的几种方式、
// 未命中帧的归属、流式消费。跨语言的契约由 rpcVectors 锁定，这里只测 TS 侧的细节。

import { describe, expect, it, vi } from 'vitest'
import {
  FrameDecoder,
  RespondError,
  RpcCallError,
  RpcEndpoint,
  SendError,
  encodeFrame,
  type Frame,
  type FrameMode,
  type RpcConfig,
  type Transport,
} from '../index'

class FakeTransport implements Transport {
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

function setup(config: RpcConfig = {}): { endpoint: RpcEndpoint; transport: FakeTransport } {
  const transport = new FakeTransport()
  return { endpoint: new RpcEndpoint(transport, config), transport }
}

/** 响应方收到的入站请求帧：Route-Id 是组装 id，无 Mode */
function inboundRequest(routeId: string, id: string | number = 's1'): Frame {
  const body = new TextEncoder().encode(
    JSON.stringify({ jsonrpc: '2.0', id, method: 'm', params: {} }),
  )
  return {
    header: { ext: [], source: 'caller', routeId },
    body,
  }
}

function withMode(frame: Frame, mode: FrameMode): Frame {
  return { ...frame, header: { ...frame.header, mode } }
}

/** 让微任务跑干净 */
async function flush(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve()
}

async function incoming(endpoint: RpcEndpoint, routeId: string, id: string | number = 's1') {
  const inbound = await endpoint.onFrame(inboundRequest(routeId, id))
  if (inbound.kind !== 'request') throw new Error(`expected a request, got ${inbound.kind}`)
  return inbound.request
}

describe('终态记账', () => {
  it('第二次 final 被拒绝，线上只有一帧', async () => {
    const { endpoint, transport } = setup()
    const ctx = await incoming(endpoint, 'caller:c1')

    await ctx.respond({ ok: true })
    // 终态恰好一次：第二帧在框架侧被拦截，返回值让调用方知道
    await expect(ctx.respond({ again: true })).rejects.toMatchObject({ reason: 'alreadyFinal' })
    await expect(ctx.respondPayload({ body: new Uint8Array(0) })).rejects.toBeInstanceOf(RespondError)

    expect(transport.frames).toHaveLength(1)
    expect(transport.frames[0].header.mode).toBe('final')
    expect(transport.frames[0].header.source).toBeUndefined()
  })

  it('respond 携带的 binary 与 body 分开交付', async () => {
    const { endpoint, transport } = setup()
    const ctx = await incoming(endpoint, 'caller:c1', 7)
    const binary = Uint8Array.from([1, 2])
    await ctx.respond({ users: [] }, binary)

    const [frame] = transport.frames
    expect(new TextDecoder().decode(frame.body)).toBe('{"jsonrpc":"2.0","id":7,"result":{"users":[]}}')
    expect(frame.binary).toEqual(binary)
  })
})

describe('取消信号与上下文释放', () => {
  it('cancel 意图帧唤醒等待中的业务逻辑', async () => {
    const { endpoint } = setup()
    const ctx = await incoming(endpoint, 'caller:c1')
    expect(ctx.isCancelled()).toBe(false)

    let woke = false
    void ctx.cancelled().then(() => {
      woke = true
    })
    await flush()
    expect(woke).toBe(false)

    const inbound = await endpoint.onFrame(
      withMode({ header: { ext: [], routeId: 'caller:c1' }, body: new Uint8Array(0) }, 'cancel'),
    )
    expect(inbound).toEqual({ kind: 'cancelRequested', routeId: 'caller:c1' })
    await flush()
    expect(woke).toBe(true)
    expect(ctx.isCancelled()).toBe(true)
    // 已经取消过的请求，再等立即返回
    await ctx.cancelled()
  })

  it('release 把请求移出 cancel 查表，心跳随之停止', async () => {
    vi.useFakeTimers()
    try {
      const { endpoint, transport } = setup()
      const ctx = await incoming(endpoint, 'caller:c1')
      ctx.heartbeat()
      ctx.release()

      await vi.advanceTimersByTimeAsync(90_000)
      expect(transport.frames).toHaveLength(0)

      const inbound = await endpoint.onFrame(
        withMode({ header: { ext: [], routeId: 'caller:c1' }, body: new Uint8Array(0) }, 'cancel'),
      )
      expect(inbound.kind).toBe('unmatched')
    } finally {
      vi.useRealTimers()
    }
  })

  it('终态之后等待 cancel 的回调也会返回，不会一直挂起', async () => {
    const { endpoint } = setup()
    const ctx = await incoming(endpoint, 'caller:c1')
    let woke = false
    void ctx.cancelled().then(() => {
      woke = true
    })
    await ctx.respond(null)
    await flush()
    expect(woke).toBe(true)
  })
})

describe('放弃等待的几种方式', () => {
  it('abandon 让调用以 cancelled 收敛，发一帧 cancel，晚到的终态交给适配层', async () => {
    const { endpoint, transport } = setup()
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    expect(transport.frames).toHaveLength(1)

    call.abandon()
    await expect(call.promise).rejects.toMatchObject({ kind: 'cancelled' })
    expect(transport.frames).toHaveLength(2)
    expect(transport.frames[1].header.mode).toBe('cancel')

    const late = withMode(
      {
        header: { ext: [], source: '#t', routeId: 'c1' },
        body: new TextEncoder().encode('{"jsonrpc":"2.0","id":"s1","result":1}'),
      },
      'final',
    )
    expect((await endpoint.onFrame(late)).kind).toBe('unmatched')
  })

  it('AbortSignal 触发等价于放弃等待', async () => {
    const { endpoint, transport } = setup()
    const controller = new AbortController()
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' }, { signal: controller.signal })
    await flush()

    controller.abort()
    await expect(call.promise).rejects.toMatchObject({ kind: 'cancelled' })
    expect(transport.frames.map((frame) => frame.header.mode)).toEqual([undefined, 'cancel'])
  })

  it('已经中止的信号让调用立即收敛，请求仍发出过再被取消', async () => {
    const { endpoint, transport } = setup()
    const controller = new AbortController()
    controller.abort()
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' }, { signal: controller.signal })

    await expect(call.promise).rejects.toMatchObject({ kind: 'cancelled' })
    expect(transport.frames).toHaveLength(2)
  })

  it('显式 cancel 只是意图：继续等真实终态，第二次 cancel 不重发', async () => {
    const { endpoint, transport } = setup()
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()

    expect(call.cancel()).toBe(true)
    expect(call.cancel()).toBe(false)
    expect(endpoint.cancel('nobody')).toBe(false)
    const cancel = transport.frames[1]
    expect(cancel.header).toMatchObject({ mode: 'cancel', target: '#t', routeId: 'c1' })
    expect(cancel.header.source).toBeUndefined()
    expect(new TextDecoder().decode(cancel.body)).toBe('{"jsonrpc":"2.0","method":"$/cancel","params":{}}')

    const terminal = withMode(
      {
        header: { ext: [], source: '#t', routeId: 'c1' },
        body: new TextEncoder().encode('{"jsonrpc":"2.0","id":"s1","result":42}'),
      },
      'final',
    )
    await endpoint.onFrame(terminal)
    await expect(call.promise).resolves.toMatchObject({ result: 42 })
  })

  it('断连让全部调用以 closed 收敛，不发 cancel', async () => {
    const { endpoint, transport } = setup()
    const first = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    const second = endpoint.callWith({ target: '#t', method: 'm', id: 's2', raw: 'c2' })
    await flush()
    const sent = transport.frames.length

    endpoint.onDisconnected()
    await expect(first.promise).rejects.toMatchObject({ kind: 'closed' })
    await expect(second.promise).rejects.toMatchObject({ kind: 'closed' })
    expect(transport.frames).toHaveLength(sent)
  })

  it('出站通道不可用时调用以 notReady 收敛，不发 cancel', async () => {
    const { endpoint, transport } = setup()
    transport.down = true
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })

    await expect(call.promise).rejects.toMatchObject({ kind: 'notReady' })
    expect(transport.frames).toHaveLength(0)
  })
})

describe('调用参数', () => {
  it('request() 生成字符串 id 与不含冒号的 raw，请求 body 的键序固定', async () => {
    const { endpoint, transport } = setup()
    const made = endpoint.request('#core-fs', 'fs/readFile', { path: 'a' })
    expect(made.id).not.toContain(':')
    expect(made.raw).not.toContain(':')
    expect(made.timeoutMs).toBeNull()

    const again = endpoint.request('#core-fs', 'fs/readFile', null)
    expect(again.id).not.toBe(made.id)
    expect(again.raw).not.toBe(made.raw)

    const call = endpoint.callWith(made)
    await flush()
    const [frame] = transport.frames
    expect(frame.header).toMatchObject({ target: '#core-fs', routeId: made.raw })
    // 键序是两端共同遵守的确定性约束：jsonrpc、id、method、params
    expect(new TextDecoder().decode(frame.body)).toBe(
      `{"jsonrpc":"2.0","id":"${made.id}","method":"fs/readFile","params":{"path":"a"}}`,
    )
    call.abandon()
  })

  it('params 为 null 时不序列化该键', async () => {
    const { endpoint, transport } = setup()
    const call = endpoint.callWith({ target: '#t', method: 'm', params: null, id: 's1', raw: 'c1' })
    await flush()
    expect(new TextDecoder().decode(transport.frames[0].body)).toBe('{"jsonrpc":"2.0","id":"s1","method":"m"}')
    call.abandon()
  })

  it('不合规范的入参在发出任何帧之前被拒绝', () => {
    const { endpoint, transport } = setup()
    const base = { target: '#t', method: 'm', id: 's1' }
    expect(() => endpoint.callWith({ ...base, raw: 'a:b' })).toThrow(RpcCallError)
    expect(() => endpoint.callWith({ ...base, raw: 'a:b' })).toThrow(/raw must not contain/)
    expect(() => endpoint.callWith({ ...base, target: '' })).toThrow(/target/)
    expect(() => endpoint.callWith({ ...base, id: 'x\r\ny' })).toThrow(/id/)
    expect(transport.frames).toHaveLength(0)
  })

  it('raw 或 id 已在途时登记被拒', async () => {
    const { endpoint } = setup()
    const first = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    expect(() => endpoint.callWith({ target: '#t', method: 'm', id: 's2', raw: 'c1' })).toThrow(RpcCallError)
    try {
      endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c2' })
      throw new Error('expected rawConflict')
    } catch (error) {
      expect(error).toBeInstanceOf(RpcCallError)
      expect((error as RpcCallError).kind).toBe('rawConflict')
    }
    first.abandon()
  })

  it('缺省超时来自接入配置；不配置就不限时', async () => {
    vi.useFakeTimers()
    try {
      const limited = new RpcEndpoint(new FakeTransport(), { defaultCallTimeoutMs: 1000 })
      const timed = limited.call('#t', 'm')
      const outcome = timed.then(
        () => 'resolved',
        (error: RpcCallError) => error.kind,
      )
      await vi.advanceTimersByTimeAsync(1000)
      expect(await outcome).toBe('timeout')

      const unlimited = new RpcEndpoint(new FakeTransport())
      const pending = unlimited.call('#t', 'm')
      let settled = false
      void pending.then(
        () => {
          settled = true
        },
        () => {
          settled = true
        },
      )
      await vi.advanceTimersByTimeAsync(24 * 60 * 60 * 1000)
      expect(settled).toBe(false)
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('未命中帧的归属', () => {
  it('没有对应在途对象的 final / progress / cancel 交给适配层，heartbeat 直接忽略', async () => {
    const { endpoint } = setup()
    const bare = (mode: FrameMode): Frame => withMode({ header: { ext: [], routeId: 'nobody:r1' }, body: new Uint8Array(0) }, mode)

    for (const mode of ['final', 'progress', 'cancel'] as const) {
      expect((await endpoint.onFrame(bare(mode))).kind).toBe('unmatched')
    }
    expect((await endpoint.onFrame(bare('heartbeat'))).kind).toBe('consumed')
  })

  it('可交付的入站消息不算未命中', async () => {
    const { endpoint } = setup()
    const inbound = await endpoint.onFrame(inboundRequest('caller:r1'))
    expect(inbound.kind).toBe('request')
    if (inbound.kind === 'request') {
      expect(inbound.request.routeId).toBe('caller:r1')
      expect(inbound.request.binary).toBeUndefined()
      await inbound.request.respond(null)
    }
  })

  it('带本端不认识的 Route-Id 的回包不按 id 关联，也不回协议错误，调用各收各的终态（规范 M-11）', async () => {
    const { endpoint, transport } = setup()
    const first = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    const second = endpoint.callWith({ target: '#t', method: 'm', id: 's2', raw: 'c2' })
    await flush()
    expect(transport.frames).toHaveLength(2)
    const encode = (text: string) => new TextEncoder().encode(text)

    // body 的 id 恰好是在途调用 s2 的 id：无 Mode 与显式 final 一样，原样交给适配层
    for (const mode of [undefined, 'final'] as const) {
      const frame = { header: { ext: [], routeId: 'web-other', mode }, body: encode('{"jsonrpc":"2.0","id":"s2","result":{"size":9}}') }
      expect(await endpoint.onFrame(frame)).toEqual({ kind: 'unmatched', frame })
    }
    // 晚到的框架错误（id:null）：是回包，不是入站请求，不回复
    const late = { header: { ext: [], routeId: 'web-other' }, body: encode('{"jsonrpc":"2.0","id":null,"error":{"code":-32005,"message":"route expired"}}') }
    expect((await endpoint.onFrame(late)).kind).toBe('unmatched')
    await flush()
    expect(transport.frames).toHaveLength(2) // 除两条请求外没有任何帧

    for (const [route, id] of [['c1', 's1'], ['c2', 's2']] as const) {
      const terminal = withMode(
        { header: { ext: [], source: '#t', routeId: route }, body: encode(`{"jsonrpc":"2.0","id":"${id}","result":{"size":1}}`) },
        'final',
      )
      expect((await endpoint.onFrame(terminal)).kind).toBe('consumed')
    }
    await expect(first.promise).resolves.toMatchObject({ result: { size: 1 } })
    await expect(second.promise).resolves.toMatchObject({ result: { size: 1 } })
  })
})

describe('流式调用', () => {
  const progress = (routeId: string, n: number): Frame => ({
    header: { ext: [], source: '#t', routeId, mode: 'progress' },
    body: new TextEncoder().encode(`{"n":${n}}`),
  })
  const terminal = (routeId: string, id = 's1'): Frame => ({
    header: { ext: [], source: '#t', routeId, mode: 'final' },
    body: new TextEncoder().encode(`{"jsonrpc":"2.0","id":"${id}","result":"done"}`),
  })

  it('已经到达的 progress 先于终态交付，终态之后 next() 返回 null', async () => {
    const { endpoint } = setup()
    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    await endpoint.onFrame(progress('c1', 1))
    await endpoint.onFrame(progress('c1', 2))
    await endpoint.onFrame(terminal('c1'))

    const first = await stream.next()
    const second = await stream.next()
    const last = await stream.next()
    expect(first?.kind).toBe('progress')
    expect(second?.kind).toBe('progress')
    expect(last).toEqual({
      kind: 'final',
      result: { ok: true, output: { result: 'done' } },
    })
    expect(await stream.next()).toBeNull()
  })

  it('超过队列容量的 progress 被丢弃，终态不受影响', async () => {
    const { endpoint } = setup()
    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    for (let n = 0; n < 70; n++) await endpoint.onFrame(progress('c1', n))
    await endpoint.onFrame(terminal('c1'))

    let delivered = 0
    for (;;) {
      const event = await stream.next()
      if (event === null || event.kind === 'final') break
      delivered++
    }
    expect(delivered).toBe(64)
  })

  it('非流式调用忽略 progress', async () => {
    const { endpoint } = setup()
    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    await endpoint.onFrame(progress('c1', 1))
    await endpoint.onFrame(terminal('c1'))
    await expect(call.promise).resolves.toMatchObject({ result: 'done' })
  })

  it('迭代提前退出等价于 Rust 侧 drop 掉流：本地收敛为 cancelled，发一帧 cancel', async () => {
    const { endpoint, transport } = setup()
    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    await endpoint.onFrame(progress('c1', 1))

    for await (const event of stream) {
      if (event.kind === 'progress') break
    }
    expect(transport.frames.map((frame) => frame.header.mode)).toEqual([undefined, 'cancel'])
    // 放弃之后，晚到的终态不再属于这个调用
    expect((await endpoint.onFrame(terminal('c1'))).kind).toBe('unmatched')
  })

  it('读到终态之后才离开迭代，不发 cancel', async () => {
    const { endpoint, transport } = setup()
    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' })
    await flush()
    await endpoint.onFrame(terminal('c1'))

    const kinds: string[] = []
    for await (const event of stream) kinds.push(event.kind)
    expect(kinds).toEqual(['final'])
    expect(transport.frames).toHaveLength(1)
  })

  it('signal 中止让流式调用以 cancelled 终态结束', async () => {
    const { endpoint, transport } = setup()
    const controller = new AbortController()
    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' }, { signal: controller.signal })
    await flush()

    controller.abort()
    expect(await stream.next()).toMatchObject({ kind: 'final', result: { ok: false, error: { kind: 'cancelled' } } })
    expect(transport.frames.map((frame) => frame.header.mode)).toEqual([undefined, 'cancel'])
  })

  it('调用收敛后 signal 上的监听被移除，之后再中止不影响这次调用', async () => {
    const { endpoint, transport } = setup()
    const controller = new AbortController()
    const remove = vi.spyOn(controller.signal, 'removeEventListener')

    const stream = endpoint.callStreaming({ target: '#t', method: 'm', id: 's1', raw: 'c1' }, { signal: controller.signal })
    await flush()
    await endpoint.onFrame(terminal('c1'))
    expect((await stream.next())?.kind).toBe('final')

    const call = endpoint.callWith({ target: '#t', method: 'm', id: 's2', raw: 'c2' }, { signal: controller.signal })
    await flush()
    await endpoint.onFrame(terminal('c2', 's2'))
    await expect(call.promise).resolves.toMatchObject({ result: 'done' })

    expect(remove).toHaveBeenCalledTimes(2)
    controller.abort()
    await flush()
    expect(transport.frames).toHaveLength(2)
  })
})

describe('codec', () => {
  it('逐字节喂入时分帧器一直等待，最后一字节到齐才产出一帧', () => {
    const original: Frame = {
      header: { ext: [['X-Custom', 'abc']], routeId: 'a:c1', mode: 'progress' },
      body: new TextEncoder().encode('{"seq":1}'),
      binary: Uint8Array.from([0, 255, 7]),
    }
    const bytes = encodeFrame(original)
    const decoder = new FrameDecoder()
    let produced = 0
    for (const byte of bytes) produced += decoder.push(Uint8Array.from([byte])).length
    expect(produced).toBe(1)
  })

  it('空 binary 归一化为不带 Binary-Length', () => {
    const frame: Frame = { header: { ext: [], target: '#t' }, body: new Uint8Array(0), binary: new Uint8Array(0) }
    expect(new TextDecoder().decode(encodeFrame(frame))).toBe('Content-Length: 0\r\nTarget: #t\r\n\r\n')
  })
})
