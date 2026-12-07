// 出站通道抽象：核心与传输之间唯一的接缝。核心零 IO，所有出站帧都经这里交给适配层。

import type { Frame, FrameMode } from './types'

export interface Transport {
  /** 可等待容量的发送：请求、回复、通知、心跳。失败时 reject 一个 SendError */
  send(frame: Frame): Promise<void>
  /** 非阻塞发送：cancel 的发送路径。失败时抛 SendError，调用方只记日志 */
  trySend(frame: Frame): void
}

/** 响应方向的帧：Route-Id 原样、无 Target、核心不设 Source（规范 RE-1、RE-3） */
export function responseFrame(
  routeId: string,
  body: Uint8Array,
  binary: Uint8Array | undefined,
  mode: FrameMode,
  ext: [string, string][],
): Frame {
  return {
    header: { routeId, mode, ext },
    body,
    binary,
  }
}
