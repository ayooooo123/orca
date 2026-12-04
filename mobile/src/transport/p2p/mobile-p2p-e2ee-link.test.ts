import { describe, expect, it } from 'vitest'
import { encodePairingOffer } from '../../../../src/shared/remote-runtime/pairing/pairing'
import { PAIRING_OFFER_VERSION } from '../../../../src/shared/remote-runtime/pairing/mobile-relay-pairing-offer'
import { decodePairingUrl } from '../../pairing/pairing'
import { connectMobileP2PForPairing } from '../../pairing/mobile-p2p-physical-client'
import { MobileE2EEAuthenticationError } from '../encryption/mobile-e2ee-v2-physical-channel'
import type { P2PBridge, P2PSocketEventHandlers } from './bare-p2p-bridge-types'
import { MobileP2PE2eeLink } from './mobile-p2p-e2ee-link'
import nacl from 'tweetnacl'
import { Buffer } from 'buffer'
import { DesktopMobileE2EEV2Session } from '../../../../src/main/runtime/rpc/mobile/e2ee/mobile-e2ee-v2-desktop-session'

describe('Mobile Holepunch P2P QR offer + E2EE v2 link', () => {
  it('decodes QR pairing URL with p2p peerPublicKeyB64 and completes E2EE v2 RPC', async () => {
    const desktopE2ee = nacl.box.keyPair()
    const desktopPublicKeyB64 = Buffer.from(desktopE2ee.publicKey).toString('base64')
    const p2pPeerPublicKeyB64 = Buffer.alloc(32, 0x42).toString('base64')
    const deviceToken = 'test-p2p-pairing-token-123456'

    const qrUrl = encodePairingOffer({
      v: PAIRING_OFFER_VERSION,
      endpoint: 'ws://192.168.1.50:6768',
      deviceToken,
      publicKeyB64: desktopPublicKeyB64,
      pairedDeviceId: 'dev-1',
      scope: 'mobile',
      p2p: {
        v: 1,
        peerPublicKeyB64: p2pPeerPublicKeyB64
      }
    })

    const decoded = decodePairingUrl(qrUrl)
    expect(decoded).not.toBeNull()
    expect(decoded?.p2p).toEqual({ v: 1, peerPublicKeyB64: p2pPeerPublicKeyB64 })

    // Wire a mock P2PBridge directly to a real DesktopMobileE2EEV2Session
    let desktopSession: DesktopMobileE2EEV2Session | null = null
    let authed = false
    const mockBridge: P2PBridge = {
      isAvailable: () => true,
      notifyNetworkChanged: () => {},
      dial: (peerKeyB64, handlers: P2PSocketEventHandlers) => {
        expect(peerKeyB64).toBe(p2pPeerPublicKeyB64)
        let state = 0
        queueMicrotask(() => {
          state = 1
          handlers.onOpen()
        })
        return {
          OPEN: 1,
          get readyState() {
            return state
          },
          bufferedAmount: 0,
          send: (frame) => {
            if (typeof frame !== 'string') {
              return
            }
            if (!desktopSession) {
              const hello = JSON.parse(frame)
              desktopSession = DesktopMobileE2EEV2Session.create({
                hello,
                serverSecretKey: desktopE2ee.secretKey,
                expectedContext: { transport: 'p2p', p2pPeerKeyB64: p2pPeerPublicKeyB64 }
              })
              expect(desktopSession).not.toBeNull()
              queueMicrotask(() => handlers.onText(JSON.stringify(desktopSession!.ready)))
              return
            }
            const plain = desktopSession.openText(frame)
            expect(plain).not.toBeNull()
            const parsed = JSON.parse(plain!)
            if (!authed && parsed.type === 'e2ee_auth') {
              expect(parsed.deviceToken).toBe(deviceToken)
              expect(parsed.transcriptHashB64).toBe(desktopSession.transcriptHashB64)
              authed = true
              const reply = desktopSession.sealText(
                JSON.stringify({
                  type: 'e2ee_authenticated',
                  v: 2,
                  transcriptHashB64: desktopSession.transcriptHashB64
                })
              )
              queueMicrotask(() => handlers.onText(reply))
              return
            }
            const rpcReply = desktopSession.sealText(
              JSON.stringify({ id: parsed.id, ok: true, result: { method: parsed.method } })
            )
            queueMicrotask(() => handlers.onText(rpcReply))
          },
          close: () => {
            state = 3
          },
          destroy: () => {
            state = 3
          }
        }
      }
    }

    const client = connectMobileP2PForPairing({
      p2p: decoded!.p2p!,
      deviceToken,
      desktopPublicKeyB64,
      bridge: mockBridge
    })
    const res = await client.sendRequest('status.get', {})
    expect(res).toEqual({ id: 'p2p-pair-1', ok: true, result: { method: 'status.get' } })
    client.close()
  })

  it('surfaces MobileE2EEAuthenticationError on close code 4001', async () => {
    const desktopE2ee = nacl.box.keyPair()
    const desktopPublicKeyB64 = Buffer.from(desktopE2ee.publicKey).toString('base64')
    const p2pPeerPublicKeyB64 = Buffer.alloc(32, 0x99).toString('base64')

    const mockBridge: P2PBridge = {
      isAvailable: () => true,
      notifyNetworkChanged: () => {},
      dial: (_peerKeyB64, handlers) => {
        queueMicrotask(() => {
          handlers.onClose(4001, 'Unauthorized')
        })
        return {
          OPEN: 1,
          readyState: 1,
          bufferedAmount: 0,
          send: () => {},
          close: () => {},
          destroy: () => {}
        }
      }
    }

    const err = await new Promise<Error>((resolve) => {
      new MobileP2PE2eeLink({
        peerPublicKeyB64: p2pPeerPublicKeyB64,
        deviceToken: 'bad-token',
        desktopPublicKeyB64,
        bridge: mockBridge,
        onAuthenticated: () => {},
        onText: () => {},
        onBinary: () => {},
        onError: (e) => resolve(e)
      })
    })
    expect(err).toBeInstanceOf(MobileE2EEAuthenticationError)
  })
})
