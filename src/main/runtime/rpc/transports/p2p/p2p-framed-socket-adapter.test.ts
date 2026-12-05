import { PassThrough } from 'node:stream'
import { describe, expect, it, vi } from 'vitest'
import { P2PFramedSocketAdapter } from './p2p-framed-socket-adapter'

describe('P2PFramedSocketAdapter error handling', () => {
  it('closes cleanly without throwing when stream emits error with zero error listeners', () => {
    const stream = new PassThrough()
    const onClosed = vi.fn()
    const adapter = new P2PFramedSocketAdapter(stream, {
      maxInboundBytes: 1024,
      onMessage: () => {},
      onClosed
    })

    const err = Object.assign(new Error('connection reset by peer'), { code: 'ECONNRESET' })
    expect(() => stream.emit('error', err)).not.toThrow()
    expect(adapter.readyState).toBe(3)
    expect(onClosed).toHaveBeenCalledTimes(1)
    expect(onClosed).toHaveBeenCalledWith(1006, 'connection reset by peer')
  })

  it('forwards error to attached error listeners and still closes cleanly', () => {
    const stream = new PassThrough()
    const onClosed = vi.fn()
    const onError = vi.fn()
    const adapter = new P2PFramedSocketAdapter(stream, {
      maxInboundBytes: 1024,
      onMessage: () => {},
      onClosed
    })
    adapter.on('error', onError)

    const err = Object.assign(new Error('connection reset by peer'), { code: 'ECONNRESET' })
    expect(() => stream.emit('error', err)).not.toThrow()
    expect(onError).toHaveBeenCalledTimes(1)
    expect(onError).toHaveBeenCalledWith(err)
    expect(onClosed).toHaveBeenCalledTimes(1)
    expect(onClosed).toHaveBeenCalledWith(1006, 'connection reset by peer')
  })
})
