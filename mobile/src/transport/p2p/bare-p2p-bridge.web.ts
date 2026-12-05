import type { P2PBridge, P2PBridgeSocket, P2PSocketEventHandlers } from './bare-p2p-bridge-types'

export const bareP2PBridge: P2PBridge = {
  isAvailable: () => false,
  warmup: () => {},
  dial: (_peerPublicKeyB64: string, handlers: P2PSocketEventHandlers): P2PBridgeSocket => {
    queueMicrotask(() => {
      handlers.onError('Holepunch P2P transport is unavailable on web')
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
  },
  notifyNetworkChanged: () => {},
  suspend: () => {},
  resume: () => {}
}
