// 帧编解码：与 Rust 的 melon-protocol codec 行为一致（规范 §1.3）。
// 两端 codec 对同一帧的编码结果必须逐字节相同，由 K 系列向量锁定。

import { CodecError } from './errors'
import { isFrameMode, type Frame, type FrameMode } from './types'

/** 规范编码形使用的帧头名；头名大小写敏感（规范 CD-1） */
export const HEADER_NAMES = {
  contentLength: 'Content-Length',
  binaryLength: 'Binary-Length',
  target: 'Target',
  source: 'Source',
  routeId: 'Route-Id',
  mode: 'Mode',
} as const

/** 单帧裸数据载荷上限 */
export const MAX_BINARY_LENGTH = 8 * 1024 * 1024
/** 带 binary 时的帧总载荷上限：16MiB 减去头部余量。无 binary 的纯 JSON 帧不受此限 */
export const MAX_FRAME_PAYLOAD = 16 * 1024 * 1024 - 4096

const utf8 = new TextEncoder()
const strictUtf8 = new TextDecoder('utf-8', { fatal: true })

function concat(...parts: Uint8Array[]): Uint8Array {
  const total = parts.reduce((sum, part) => sum + part.byteLength, 0)
  const out = new Uint8Array(total)
  let offset = 0
  for (const part of parts) {
    out.set(part, offset)
    offset += part.byteLength
  }
  return out
}

/** 按规范编码形输出一帧：Content-Length、Binary-Length、Target、Source、Route-Id、Mode、扩展头 */
export function encodeFrame(frame: Frame): Uint8Array {
  const { header } = frame
  let text = `${HEADER_NAMES.contentLength}: ${frame.body.byteLength}\r\n`
  // 空 binary 归一化为不写 Binary-Length，与解码侧对齐
  if (frame.binary && frame.binary.byteLength > 0) {
    text += `${HEADER_NAMES.binaryLength}: ${frame.binary.byteLength}\r\n`
  }
  if (header.target !== undefined) text += `${HEADER_NAMES.target}: ${header.target}\r\n`
  if (header.source !== undefined) text += `${HEADER_NAMES.source}: ${header.source}\r\n`
  if (header.routeId !== undefined) text += `${HEADER_NAMES.routeId}: ${header.routeId}\r\n`
  if (header.mode !== undefined) text += `${HEADER_NAMES.mode}: ${header.mode}\r\n`
  for (const [name, value] of header.ext) text += `${name}: ${value}\r\n`
  text += '\r\n'
  return concat(utf8.encode(text), frame.body, frame.binary ?? new Uint8Array(0))
}

interface ParsedHeaders {
  contentLength?: number
  binaryLength?: number
  target?: string
  source?: string
  routeId?: string
  mode?: FrameMode
  ext: [string, string][]
}

function parseLength(value: string, name: string): number {
  const parsed = /^[0-9]+$/.test(value) ? Number(value) : NaN
  if (!Number.isSafeInteger(parsed)) {
    throw new CodecError(`Invalid ${name}: ${JSON.stringify(value)}`)
  }
  return parsed
}

function parseHeaders(bytes: Uint8Array): ParsedHeaders {
  let text: string
  try {
    text = strictUtf8.decode(bytes)
  } catch {
    throw new CodecError('Invalid UTF-8 in header')
  }

  const parsed: ParsedHeaders = { ext: [] }
  for (const line of text.split('\r\n')) {
    if (line.length === 0) continue
    // 分隔符是冒号加一个空格；不合规的行既不被识别也不进扩展头
    const sep = line.indexOf(': ')
    if (sep < 0) continue
    const key = line.slice(0, sep)
    const value = line.slice(sep + 2)
    switch (key) {
      case HEADER_NAMES.contentLength:
        parsed.contentLength = parseLength(value, 'Content-Length')
        break
      case HEADER_NAMES.binaryLength:
        parsed.binaryLength = parseLength(value, 'Binary-Length')
        break
      case HEADER_NAMES.target:
        parsed.target = value
        break
      case HEADER_NAMES.source:
        parsed.source = value
        break
      case HEADER_NAMES.routeId:
        parsed.routeId = value
        break
      case HEADER_NAMES.mode:
        // 非法 Mode 必须显式报错：静默当普通帧会把 cancel 误当调用
        if (!isFrameMode(value)) {
          throw new CodecError(`Invalid Mode header value: ${value}`)
        }
        parsed.mode = value
        break
      default:
        // 未识别头部原样保留（规范 §1.1），重编码时写回
        parsed.ext.push([key, value])
    }
  }
  return parsed
}

/** 头部结束位置（空行之后的第一个字节）；未找到返回 -1 */
function findHeaderEnd(bytes: Uint8Array, from: number): number {
  for (let i = Math.max(from, 3); i < bytes.length; i++) {
    if (bytes[i - 3] === 13 && bytes[i - 2] === 10 && bytes[i - 1] === 13 && bytes[i] === 10) {
      return i + 1
    }
  }
  return -1
}

/**
 * 增量解码器：喂入字节流，取出其中已完整的帧。
 *
 * 头、body、binary 任一段未齐时保留缓冲等待；出错时抛 CodecError 并清空缓冲，
 * 之后从空缓冲继续。
 */
export class FrameDecoder {
  private buffer: Uint8Array = new Uint8Array(0)
  private scanFrom = 0

  reset(): void {
    this.buffer = new Uint8Array(0)
    this.scanFrom = 0
  }

  push(bytes: Uint8Array): Frame[] {
    this.buffer = this.buffer.byteLength > 0 ? concat(this.buffer, bytes) : bytes.slice()
    const frames: Frame[] = []
    for (;;) {
      const frame = this.decodeOne()
      if (!frame) break
      frames.push(frame)
    }
    return frames
  }

  private decodeOne(): Frame | undefined {
    try {
      return this.tryDecode()
    } catch (error) {
      this.reset()
      throw error
    }
  }

  private tryDecode(): Frame | undefined {
    const buffer = this.buffer
    const headerEnd = findHeaderEnd(buffer, this.scanFrom)
    if (headerEnd < 0) {
      // 尾部 3 字节可能是分隔符的前缀，留待下次扫描
      this.scanFrom = Math.max(0, buffer.byteLength - 3)
      return undefined
    }

    const headers = parseHeaders(buffer.subarray(0, headerEnd - 4))
    if (headers.contentLength === undefined) {
      throw new CodecError('Missing Content-Length header')
    }
    // 上限校验在等待字节之前：超限帧不该等满，错误也必须显式
    const binaryLength = headers.binaryLength ?? 0
    if (binaryLength > MAX_BINARY_LENGTH) {
      throw new CodecError(`Binary-Length ${binaryLength} exceeds limit ${MAX_BINARY_LENGTH}`)
    }
    if (binaryLength > 0 && headers.contentLength + binaryLength > MAX_FRAME_PAYLOAD) {
      throw new CodecError(
        `frame payload ${headers.contentLength} + ${binaryLength} exceeds limit ${MAX_FRAME_PAYLOAD}`,
      )
    }

    const bodyEnd = headerEnd + headers.contentLength
    const binaryEnd = bodyEnd + binaryLength
    if (buffer.byteLength < binaryEnd) {
      // 流式分片时头、body、binary 都可能只到一部分，等待不是错误
      this.scanFrom = 0
      return undefined
    }

    const body = buffer.slice(headerEnd, bodyEnd)
    const binary = binaryLength > 0 ? buffer.slice(bodyEnd, binaryEnd) : undefined
    this.buffer = buffer.slice(binaryEnd)
    this.scanFrom = 0
    const header: Frame['header'] = { ext: headers.ext }
    if (headers.target !== undefined) header.target = headers.target
    if (headers.source !== undefined) header.source = headers.source
    if (headers.routeId !== undefined) header.routeId = headers.routeId
    if (headers.mode !== undefined) header.mode = headers.mode
    return { header, body, binary }
  }
}
