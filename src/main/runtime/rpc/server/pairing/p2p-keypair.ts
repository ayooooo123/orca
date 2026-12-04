// Persistent Ed25519 keypair for desktop's HyperDHT P2P listener, separate from the Curve25519 E2EE keypair.
import { createPrivateKey, createPublicKey, randomBytes } from 'node:crypto'
import { existsSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import {
  hardenExistingSecureFile,
  isUnreadableError,
  writeSecureJsonFile
} from '../../../../../shared/secure-storage/secure-file'
import {
  MAX_P2P_KEYPAIR_FILE_BYTES,
  P2P_KEYPAIR_FILENAME
} from '../../../../../shared/remote-runtime/host-store/runtime-p2p-keypair-file'

const KEYPAIR_VERSION = 1

type P2PKeypairFile = {
  v: number
  seedB64: string
  publicKeyB64: string
}

export type P2PKeypair = {
  seed: Uint8Array
  publicKey: Uint8Array
  secretKey: Uint8Array
  publicKeyB64: string
  publicKeyHex: string
}

const ED25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex')

function deriveEd25519KeyPair(seed: Uint8Array): { publicKey: Uint8Array; secretKey: Uint8Array } {
  const seedBuf = Buffer.from(seed)
  const priv = createPrivateKey({
    key: Buffer.concat([ED25519_PKCS8_PREFIX, seedBuf]),
    format: 'der',
    type: 'pkcs8'
  })
  const spki = createPublicKey(priv).export({ format: 'der', type: 'spki' })
  const publicKey = Uint8Array.from(spki.subarray(-32))
  const secretKey = Uint8Array.from(Buffer.concat([seedBuf, publicKey]))
  return { publicKey, secretKey }
}

function keypairFromSeed(seed: Uint8Array, storedPublicKey?: Uint8Array): P2PKeypair {
  const { publicKey, secretKey } = deriveEd25519KeyPair(seed)
  const pubCopy = Uint8Array.from(publicKey)
  const secCopy = Uint8Array.from(secretKey)
  if (storedPublicKey && !Buffer.from(pubCopy).equals(Buffer.from(storedPublicKey))) {
    console.warn('[p2p] stored P2P public key does not match the seed; advertising the derived key')
  }
  return {
    seed: Uint8Array.from(seed),
    publicKey: pubCopy,
    secretKey: secCopy,
    publicKeyB64: Buffer.from(pubCopy).toString('base64'),
    publicKeyHex: Buffer.from(pubCopy).toString('hex')
  }
}

export function loadOrCreateP2PKeypair(userDataPath: string): P2PKeypair {
  const filePath = join(userDataPath, P2P_KEYPAIR_FILENAME)

  if (existsSync(filePath)) {
    try {
      hardenExistingSecureFile(filePath)
      if (statSync(filePath).size > MAX_P2P_KEYPAIR_FILE_BYTES) {
        throw new Error('P2P keypair file is too large')
      }
      const raw: P2PKeypairFile = JSON.parse(readFileSync(filePath, 'utf-8'))
      if (raw.v === KEYPAIR_VERSION && raw.seedB64) {
        const seed = Uint8Array.from(Buffer.from(raw.seedB64, 'base64'))
        const storedPublicKey = raw.publicKeyB64
          ? Uint8Array.from(Buffer.from(raw.publicKeyB64, 'base64'))
          : undefined
        if (seed.length === 32) {
          return keypairFromSeed(seed, storedPublicKey)
        }
      }
    } catch (error) {
      if (isUnreadableError(error)) {
        throw new Error(
          `Cannot read the P2P keypair at ${filePath}: the read failed. Refusing to regenerate it, which would invalidate every paired P2P device.`,
          { cause: error }
        )
      }
    }
  }

  return writeNewP2PKeypair(userDataPath)
}

/** Atomically replaces any stored P2P keypair with a fresh Ed25519 seed. */
export function writeNewP2PKeypair(
  userDataPath: string,
  write: (path: string, value: unknown) => boolean = writeSecureJsonFile
): P2PKeypair {
  const seed = Uint8Array.from(randomBytes(32))
  const keypair = keypairFromSeed(seed)
  const data: P2PKeypairFile = {
    v: KEYPAIR_VERSION,
    seedB64: Buffer.from(seed).toString('base64'),
    publicKeyB64: keypair.publicKeyB64
  }
  write(join(userDataPath, P2P_KEYPAIR_FILENAME), data)
  return keypair
}
