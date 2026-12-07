import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    // 核心零 IO：只用到定时器、Uint8Array 与 TextEncoder/TextDecoder
    environment: 'node',
    include: ['src/**/*.spec.ts'],
  },
})
