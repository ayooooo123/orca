import { Buffer } from 'buffer'
import { OrcaHolepunchP2p, type NativeP2PEvent } from '../../../modules/orca-holepunch-p2p/src'
import type { P2PBridge, P2PBridgeSocket, P2PSocketEventHandlers } from './bare-p2p-bridge-types'

const nativeModule = OrcaHolepunchP2p

type TrackedSocket = {
  connId: number
  readyState: number
  handlers: P2PSocketEventHandlers
  closed: boolean
}

let nextConnId = 1
const sockets = new Map<number, TrackedSocket>()
let emitterBound = false

function ensureListener(): void {
  if (emitterBound || !nativeModule) {
    return
  }
  emitterBound = true
  nativeModule.addListener('onP2pEvent', (event: NativeP2PEvent) => {
    const tracked = sockets.get(event.connId)
    if (!tracked || tracked.closed) {
      return
    }
    switch (event.type) {
      case 'open':
        tracked.readyState = 1
        tracked.handlers.onOpen()
        return
      case 'text':
        if (typeof event.data === 'string') {
          tracked.handlers.onText(event.data)
        }
        return
      case 'binary':
        if (typeof event.data === 'string') {
          tracked.handlers.onBinary(Uint8Array.from(Buffer.from(event.data, 'base64')))
        }
        return
      case 'error':
        tracked.handlers.onError(event.reason ?? 'P2P transport error')
        return
      case 'close':
        tracked.closed = true
        tracked.readyState = 3
        sockets.delete(event.connId)
        tracked.handlers.onClose(event.code ?? 1006, event.reason ?? '')
        return
    }
  })
}

export const bareP2PBridge: P2PBridge = {
  isAvailable: () => {
    try {
      return nativeModule?.isAvailable() === true
    } catch {
      return false
    }
  },

  warmup: () => {
    try {
      if (nativeModule && bareP2PBridge.isAvailable()) {
        ensureListener()
        nativeModule.warmup()
      }
    } catch {
      // Best-effort eager BareKit + HyperDHT bootstrap.
    }
  },

  dial: (peerPublicKeyB64: string, handlers: P2PSocketEventHandlers): P2PBridgeSocket => {
    if (!nativeModule || !bareP2PBridge.isAvailable()) {
      queueMicrotask(() => {
        handlers.onError('Holepunch P2P native module is unavailable in this build')
        handlers.onClose(1006, 'unavailable')
      })
      return {
        OPEN: 1,
        readyState: 3,
        bufferedAmount: 0,
        send: () => {},
        close: () => {},
        destroy: () => {}
      }
    }
    ensureListener()
    const connId = nextConnId++
    const tracked: TrackedSocket = {
      connId,
      readyState: 0,
      handlers,
      closed: false
    }
    sockets.set(connId, tracked)
    try {
      nativeModule.dial(connId, peerPublicKeyB64)
    } catch (error) {
      sockets.delete(connId)
      tracked.closed = true
      tracked.readyState = 3
      const message = error instanceof Error ? error.message : String(error)
      queueMicrotask(() => {
        handlers.onError(message)
        handlers.onClose(1006, message)
      })
    }

    return {
      OPEN: 1,
      get readyState() {
        return tracked.readyState
      },
      get bufferedAmount() {
        return 0
      },
      send(frame: string | Uint8Array) {
        if (tracked.closed || tracked.readyState !== 1) {
          return
        }
        if (typeof frame === 'string') {
          nativeModule.sendText(connId, frame)
        } else {
          nativeModule.sendBinaryBase64(
            connId,
            Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength).toString('base64')
          )
        }
      },
      close(code = 1000, reason = '') {
        if (tracked.closed) {
          return
        }
        tracked.closed = true
        tracked.readyState = 3
        sockets.delete(connId)
        try {
          nativeModule.close(connId, code, reason)
        } catch {
          // Best effort on teardown.
        }
      },
      destroy() {
        if (tracked.closed) {
          return
        }
        tracked.closed = true
        tracked.readyState = 3
        sockets.delete(connId)
        try {
          nativeModule.destroy(connId)
        } catch {
          // Best effort on teardown.
        }
      }
    }
  },

  notifyNetworkChanged: () => {
    try {
      if (nativeModule && bareP2PBridge.isAvailable()) {
        nativeModule.networkChanged()
      }
    } catch {
      // Best effort DHT refresh.
    }
  },

  suspend: () => {
    try {
      if (nativeModule && bareP2PBridge.isAvailable()) {
        nativeModule.suspend()
      }
    } catch {
      // Best effort DHT suspend.
    }
  },

  resume: () => {
    try {
      if (nativeModule && bareP2PBridge.isAvailable()) {
        nativeModule.resume()
      }
    } catch {
      // Best effort DHT resume.
    }
  }
}
