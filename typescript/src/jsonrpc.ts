// JSON-RPC 便利层的严格解析与确定性序列化，与 Rust 的 jsonrpc 模块同构。
//
// Router 与原始帧接口不校验 body（规范 §1.4）；这里的规则只约束便利层。
// 序列化的键序、紧凑编码与非 ASCII 原样输出是两端共同遵守的确定性约束。

import type { JsonId, RpcErrorShape } from './types'

/** SDK 发起 cancel 帧的缺省 body（规范 CA-1），两端逐字节一致 */
export const CANCEL_BODY = '{"jsonrpc":"2.0","method":"$/cancel","params":{}}'
/** 取消终态的错误码（规范 D3） */
export const CANCELLED_CODE = -32800
/** 响应侧便利层生成的协议错误（规范 RE-10） */
export const PARSE_ERROR = -32700
export const INVALID_REQUEST = -32600

const utf8 = new TextEncoder()
const strictUtf8 = new TextDecoder('utf-8', { fatal: true })

type JsonObject = Record<string, unknown>

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

/** 解析 body。不是合法 JSON、或不是合法 UTF-8 时返回 undefined。 */
export function parseJson(body: Uint8Array): unknown {
  let text: string
  try {
    text = strictUtf8.decode(body)
  } catch {
    return undefined
  }
  try {
    return JSON.parse(text) as unknown
  } catch {
    return undefined
  }
}

export function utf8Bytes(text: string): Uint8Array {
  return utf8.encode(text)
}

// ── 序列化：键序即书写顺序，紧凑编码 ──

/** 请求 body；params 为 null 或 undefined 时不写该键 */
export function serializeRequest(id: string, method: string, params: unknown): Uint8Array {
  const head = `{"jsonrpc":"2.0","id":${JSON.stringify(id)},"method":${JSON.stringify(method)}`
  const tail = params === null || params === undefined ? '}' : `,"params":${JSON.stringify(params)}}`
  return utf8Bytes(head + tail)
}

/** 成功回复的 body。id 原样回带：字符串或数字都保持调用方给的 JSON 值（规范 RE-4） */
export function serializeResult(id: JsonId, result: unknown): Uint8Array {
  const value = result === undefined ? null : result
  return utf8Bytes(`{"jsonrpc":"2.0","id":${JSON.stringify(id)},"result":${JSON.stringify(value)}}`)
}

/** 错误回复的 body。协议错误传 id 为 null */
export function serializeError(
  id: JsonId | null,
  code: number,
  message: string,
  data?: unknown,
): Uint8Array {
  const idText = id === null ? 'null' : JSON.stringify(id)
  const dataText = data === undefined ? '' : `,"data":${JSON.stringify(data)}`
  const error = `{"code":${JSON.stringify(code)},"message":${JSON.stringify(message)}${dataText}}`
  return utf8Bytes(`{"jsonrpc":"2.0","id":${idText},"error":${error}}`)
}

/** 通知 body：无 id（规范 NO-1） */
export function serializeNotification(method: string, params: unknown): Uint8Array {
  const tail = params === null || params === undefined ? '}' : `,"params":${JSON.stringify(params)}}`
  return utf8Bytes(`{"jsonrpc":"2.0","method":${JSON.stringify(method)}${tail}`)
}

// ── 终态帧的严格解释（规范 §2.4 的 parse_response_envelope）──

export interface ResponseEnvelope {
  /** 允许为 null，但 null 不参与 id 匹配 */
  id: unknown
  result?: unknown
  error?: RpcErrorShape
}

/** 校验 jsonrpc、id 字段存在、result / error 恰好一个，以及 error 对象结构 */
export function parseResponseEnvelope(body: Uint8Array): ResponseEnvelope | undefined {
  const value = parseJson(body)
  if (!isObject(value) || value.jsonrpc !== '2.0' || !('id' in value)) return undefined
  const hasResult = 'result' in value
  const hasError = 'error' in value
  if (hasResult && !hasError) return { id: value.id, result: value.result }
  if (!hasResult && hasError) {
    const { error } = value
    if (!isObject(error) || !Number.isInteger(error.code) || typeof error.message !== 'string') {
      return undefined
    }
    return { id: value.id, error: { code: error.code as number, message: error.message, data: error.data } }
  }
  return undefined
}

// ── 入站 body 的分类（规范 RE-10）──

export type Incoming =
  | { kind: 'notJson' }
  | { kind: 'request'; id: JsonId; method: string; params: unknown }
  | { kind: 'notification'; method: string; params: unknown }
  /** 有 method 且无 id 的通知形态但不合法：记录后丢弃，不回复 */
  | { kind: 'invalidNotification' }
  /** 其余不合法输入：带 Route-Id 时回 -32600 */
  | { kind: 'invalidRequest' }

export function parseIncoming(body: Uint8Array): Incoming {
  const value = parseJson(body)
  if (value === undefined) return { kind: 'notJson' }
  if (!isObject(value)) return { kind: 'invalidRequest' }
  if (typeof value.method !== 'string') return { kind: 'invalidRequest' }
  // params 缺省或为 null 是 melon 约定的「无参数」形态，按合法处理
  const params = 'params' in value ? value.params : null
  const shapeOk = value.jsonrpc === '2.0' && (params === null || isObject(params) || Array.isArray(params))
  if (!('id' in value)) {
    return shapeOk ? { kind: 'notification', method: value.method, params } : { kind: 'invalidNotification' }
  }
  const { id } = value
  const idOk = typeof id === 'string' || (typeof id === 'number' && Number.isFinite(id))
  return shapeOk && idOk ? { kind: 'request', id, method: value.method, params } : { kind: 'invalidRequest' }
}
