import {
  throwIfSignalAborted,
  waitForPromiseWithSignal
} from '../../../../src/shared/concurrency/abort-signal-reason'
import { sharedPromiseSettlementWaiters } from '../../../../src/shared/concurrency/promise-settlement-waiters'
import type { ConnectionLogSink } from '../../diagnostics/connection/connection-log-types'
import type { HostP2PEndpoint } from '../../host-catalog/host-profile'
import type { ConnectionState } from '../connection/connection-state'
import { settleMobileRuntimeCapabilities } from '../connection/mobile-runtime-capability-negotiation'
import { MobileE2EEAuthenticationError } from '../encryption/mobile-e2ee-v2-physical-channel'
import { MobileRelayConnectWaiters } from '../relay/mobile-relay-connect-waiters'
import { MobileRelayRpcStreams } from '../relay/mobile-relay-rpc-streams'
import { RelayPendingRequests } from '../relay/relay-pending-requests'
import type { RpcClient } from '../rpc/rpc-client-contract'
import { markRpcDeliveryUnknown } from '../rpc/rpc-delivery-ambiguity'
import {
  withRpcEnvelopeFields,
  type RpcEnvelopeFields,
  type RpcRequestFrame
} from '../rpc/rpc-envelope-fields'
import { openRpcRequestBudget, resolvePostConnectRequestTimeout } from '../rpc/rpc-request-budget'
import { isRpcResponse } from '../rpc/rpc-response-shape'
import {
  DECISIVE_PROBE_TIMEOUT_MS,
  livenessProbeFrame,
  RpcSessionLivenessWatchdog
} from '../rpc/rpc-session-liveness-watchdog'
import type { RpcResponse } from '../rpc/rpc-wire-types'
import type { P2PBridge } from './bare-p2p-bridge-types'
import { MobileP2PE2eeLink } from './mobile-p2p-e2ee-link'

export type MobileP2PRpcSession = RpcClient & {
  getFailure(): Error | null
}

let p2pRpcSessionSequence = 0

export function connectMobileP2PRpcSession(args: {
  p2p: HostP2PEndpoint
  deviceToken: string
  desktopPublicKeyB64: string
  requestTimeoutMs?: number
  bridge?: P2PBridge
  onLog?: ConnectionLogSink
  hostId?: string
}): MobileP2PRpcSession {
  const requestTimeoutMs = args.requestTimeoutMs ?? 30_000
  const pending = new RelayPendingRequests()
  const stateListeners = new Set<(state: ConnectionState) => void>()
  let state: ConnectionState = 'connecting'
  let lastConnectedAt: number | null = null
  let failure: Error | null = null
  let closed = false
  let logSequence = 0
  const logSessionId = `${Date.now().toString(36)}-${(++p2pRpcSessionSequence).toString(36)}`
  const livenessIdentity = {}
  const streams = new MobileRelayRpcStreams({
    nextId: () => pending.nextId(),
    sendFrame,
    waitForConnected: () => connectWaiters.wait(requestTimeoutMs)
  })

  const link = new MobileP2PE2eeLink({
    peerPublicKeyB64: args.p2p.peerPublicKeyB64,
    deviceToken: args.deviceToken,
    desktopPublicKeyB64: args.desktopPublicKeyB64,
    bridge: args.bridge,
    onOpen: () => {
      publishState('handshaking')
    },
    onAuthenticated: () => {
      void finishAuthenticatedSetup()
    },
    onText: (plaintext) => {
      livenessWatchdog.noteAuthenticatedInbound(livenessIdentity)
      handleText(plaintext)
    },
    onBinary: (plaintext) => {
      livenessWatchdog.noteAuthenticatedInbound(livenessIdentity)
      streams.handleBinary(plaintext)
    },
    onError: fail
  })

  const client: MobileP2PRpcSession = {
    async sendRequest(method, params, options) {
      if (options?.failWhenDisconnected && state !== 'connected') {
        throw new Error(`Not connected: ${method}`)
      }
      throwIfSignalAborted(options?.signal)
      const budget = openRpcRequestBudget(options)
      const connectTimeoutMs = budget.timeoutMs ?? requestTimeoutMs
      await waitForPromiseWithSignal(connectWaiters.wait(connectTimeoutMs), options?.signal)
      throwIfSignalAborted(options?.signal)
      const timeoutMs = resolvePostConnectRequestTimeout(budget, requestTimeoutMs)
      options?.beforeSend?.()
      return sendRpc(method, params, timeoutMs, false, options?.envelope, options?.signal)
    },

    subscribe(method, params, listener, options) {
      if (closed) {
        return () => {}
      }
      return streams.subscribe(method, params, listener, options)
    },

    updateTerminalSubscriptionViewport(terminal, viewport) {
      streams.updateTerminalViewport(terminal, viewport)
    },
    getState: () => state,
    getReconnectAttempt: () => 0,
    getLastConnectedAt: () => lastConnectedAt,
    getLastInboundAt: () => livenessWatchdog.getLastInboundAt() || null,
    onStateChange(listener) {
      stateListeners.add(listener)
      return () => stateListeners.delete(listener)
    },
    notifyForeground: (reason = 'focus') => {
      if (state === 'connected') {
        if (reason === 'app-resume') {
          livenessWatchdog.probeAfterBackground(livenessIdentity)
        } else {
          livenessWatchdog.probeNow(
            livenessIdentity,
            reason === 'network-change' ? DECISIVE_PROBE_TIMEOUT_MS : null
          )
        }
      }
    },
    close() {
      connectWaiters.releaseAll()
      if (closed) {
        return
      }
      closed = true
      livenessWatchdog.stop(livenessIdentity)
      link.close()
      pending.rejectAll(new Error('Client closed'))
      streams.clear()
      publishState('disconnected')
    },
    getFailure: () => failure,
    probeLivenessNow: () => {
      if (state === 'connected') {
        livenessWatchdog.probeCurrentDecisively()
      }
    }
  }

  const connectWaiters = new MobileRelayConnectWaiters(client)
  const livenessWatchdog = new RpcSessionLivenessWatchdog({
    transport: 'p2p',
    isLinkBusy: (framesArrived, silentMs) =>
      framesArrived || (silentMs < requestTimeoutMs && pending.hasWritten()),
    idleProbeMs: 15_000,
    probeTimeoutMs: 4_000,
    missedProbeLimit: 2,
    voluntaryProbeMinIntervalMs: 10_000,
    sendProbe: (_identity, id) => state === 'connected' && sendFrame(livenessProbeFrame(id)),
    onTimeout: (evidence) => {
      args.onLog?.({
        id: `p2p-liveness-${logSessionId}-${++logSequence}`,
        ts: Date.now(),
        level: 'error',
        code: 'liveness-timeout',
        path: 'p2p',
        message: 'P2P health check failed',
        detail: `${evidence.reason}; ${evidence.missedProbes}/${evidence.missedProbeLimit} probes missed; last authenticated activity ${evidence.lastInboundAgeMs}ms ago`
      })
    },
    terminate: () => fail(new Error('P2P session liveness timeout'))
  })

  return client

  async function finishAuthenticatedSetup(): Promise<void> {
    try {
      await settleMobileRuntimeCapabilities(
        (method, params) => sendRpc(method, params, requestTimeoutMs, true),
        args.hostId
      )
      if (closed) {
        return
      }
      lastConnectedAt = Date.now()
      livenessWatchdog.start(livenessIdentity)
      publishState('connected')
    } catch (error) {
      fail(error instanceof Error ? error : new Error(String(error)))
    }
  }

  function sendRpc(
    method: string,
    params: unknown,
    timeoutMs = requestTimeoutMs,
    beforeConnected = false,
    envelope?: RpcEnvelopeFields,
    signal?: AbortSignal
  ): Promise<RpcResponse> {
    if (closed || (!beforeConnected && state !== 'connected')) {
      return Promise.reject(new Error('P2P session not connected'))
    }
    const id = pending.nextId()
    let timer: ReturnType<typeof setTimeout>
    const response = new Promise<RpcResponse>((resolve, reject) => {
      timer = setTimeout(() => {
        pending.drop(id)
        reject(markRpcDeliveryUnknown(new Error(`P2P RPC timed out: ${method}`)))
      }, timeoutMs)
      pending.track(id, { resolve, reject, timer, written: false })
      if (!sendFrame({ id, method, params, envelope })) {
        clearTimeout(timer)
        pending.drop(id)
        reject(new Error('P2P E2EE channel not ready'))
        return
      }
      pending.markWritten(id)
    })
    return signal
      ? sharedPromiseSettlementWaiters(response).wait({
          signal,
          onAbandon: () => {
            pending.drop(id)
            clearTimeout(timer)
          }
        })
      : response
  }

  function sendFrame({ envelope, ...request }: RpcRequestFrame): boolean {
    const wire = withRpcEnvelopeFields({ ...request, deviceToken: args.deviceToken }, envelope)
    return link.sendText(JSON.stringify(wire))
  }

  function handleText(plaintext: string): void {
    let value: unknown
    try {
      value = JSON.parse(plaintext)
    } catch {
      return
    }
    if (isRpcResponse(value)) {
      livenessWatchdog.noteProbeReply(livenessIdentity, value.id)
      if (!pending.settle(value)) {
        streams.handleResponse(value)
      }
    }
  }

  function publishState(next: ConnectionState): void {
    if (state === next) {
      return
    }
    state = next
    for (const listener of stateListeners) {
      listener(next)
    }
  }

  function fail(error: Error): void {
    if (closed) {
      return
    }
    closed = true
    failure = error
    livenessWatchdog.stop(livenessIdentity)
    streams.clear()
    link.close()
    pending.rejectAll(error)
    publishState(error instanceof MobileE2EEAuthenticationError ? 'auth-failed' : 'disconnected')
  }
}
