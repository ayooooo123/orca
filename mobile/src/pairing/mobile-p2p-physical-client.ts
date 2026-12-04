import type { PairingP2P } from '../../../src/shared/remote-runtime/pairing/mobile-relay-pairing-offer'
import type { ConnectionLogSink } from '../diagnostics/connection/connection-log-types'
import { createPairingRelayLogger } from '../diagnostics/connection/pairing-relay-log'
import type { P2PBridge } from '../transport/p2p/bare-p2p-bridge-types'
import { MobileP2PE2eeLink } from '../transport/p2p/mobile-p2p-e2ee-link'
import { isRpcResponse } from '../transport/rpc/rpc-response-shape'
import type { RpcResponse } from '../transport/rpc/rpc-wire-types'
import type { PairingCandidateClient } from './mobile-relay-physical-client'

type PendingRequest = {
  resolve: (response: RpcResponse) => void
  reject: (error: Error) => void
  timer: ReturnType<typeof setTimeout>
}

export function connectMobileP2PForPairing(args: {
  p2p: PairingP2P
  deviceToken: string
  desktopPublicKeyB64: string
  requestTimeoutMs?: number
  bridge?: P2PBridge
  onLog?: ConnectionLogSink
}): PairingCandidateClient {
  const requestTimeoutMs = args.requestTimeoutMs ?? 30_000
  const log = createPairingRelayLogger(args.onLog)
  log('info', 'P2P: dialing desktop over HyperDHT', `${args.p2p.peerPublicKeyB64.slice(0, 12)}…`)

  const pending = new Map<string, PendingRequest>()
  let requestCounter = 0
  let closed = false
  let authenticated = false
  let resolveAuthenticated!: () => void
  let rejectAuthenticated!: (error: Error) => void
  const authenticatedPromise = new Promise<void>((resolve, reject) => {
    resolveAuthenticated = resolve
    rejectAuthenticated = reject
  })

  const link = new MobileP2PE2eeLink({
    peerPublicKeyB64: args.p2p.peerPublicKeyB64,
    deviceToken: args.deviceToken,
    desktopPublicKeyB64: args.desktopPublicKeyB64,
    bridge: args.bridge,
    onOpen: () => {
      log('info', 'P2P: Noise stream open', 'Starting E2EE v2 handshake')
    },
    onAuthenticated: () => {
      authenticated = true
      log('success', 'P2P: authenticated', 'Channel ready for RPC')
      resolveAuthenticated()
    },
    onText: (plaintext) => {
      let value: unknown
      try {
        value = JSON.parse(plaintext)
      } catch {
        return
      }
      if (!isRpcResponse(value)) {
        return
      }
      const request = pending.get(value.id)
      if (request) {
        clearTimeout(request.timer)
        pending.delete(value.id)
        request.resolve(value)
      }
    },
    onBinary: () => {},
    onError: fail
  })

  function fail(error: Error): void {
    if (closed) {
      return
    }
    closed = true
    log('warn', 'P2P: pairing stream closed', error.message)
    rejectAuthenticated(error)
    for (const request of pending.values()) {
      clearTimeout(request.timer)
      request.reject(error)
    }
    pending.clear()
    link.close()
  }

  return {
    async sendRequest(method, params) {
      await authenticatedPromise
      if (closed || !authenticated) {
        throw new Error('P2P pairing client closed')
      }
      const id = `p2p-pair-${++requestCounter}`
      return new Promise<RpcResponse>((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(id)
          reject(new Error(`P2P pairing RPC timed out: ${method}`))
        }, requestTimeoutMs)
        pending.set(id, { resolve, reject, timer })
        if (!link.sendText(JSON.stringify({ id, deviceToken: args.deviceToken, method, params }))) {
          clearTimeout(timer)
          pending.delete(id)
          reject(new Error('P2P E2EE channel not ready'))
        }
      })
    },
    close: () => {
      fail(new Error('P2P pairing client closed'))
    }
  }
}
