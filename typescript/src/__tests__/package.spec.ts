import { describe, it, expect } from 'vitest'
import { CANCEL_BODY, FRAME_MODES, HEADER_NAMES } from '../index'

describe('@melon-work/rpc 协议常量', () => {
  it('帧模式恰为五个小写值', () => {
    expect(FRAME_MODES).toEqual(['notify', 'cancel', 'heartbeat', 'progress', 'final'])
  })

  it('帧头名与规范编码形一致', () => {
    expect(HEADER_NAMES).toEqual({
      contentLength: 'Content-Length',
      binaryLength: 'Binary-Length',
      target: 'Target',
      source: 'Source',
      routeId: 'Route-Id',
      mode: 'Mode',
    })
  })

  it('cancel 缺省 body 逐字节固定', () => {
    expect(CANCEL_BODY).toBe('{"jsonrpc":"2.0","method":"$/cancel","params":{}}')
    expect(JSON.parse(CANCEL_BODY)).toEqual({ jsonrpc: '2.0', method: '$/cancel', params: {} })
  })
})
