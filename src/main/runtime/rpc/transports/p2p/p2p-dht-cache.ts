import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import type { HyperDHTNodeAddress } from 'hyperdht'

const DHT_NODES_CACHE_FILENAME = 'orca-p2p-dht-nodes.json'
const MAX_CACHED_DHT_NODES = 64
const MAX_CACHE_FILE_BYTES = 32 * 1024

type CachedDhtNodesFile = {
  v: number
  nodes: HyperDHTNodeAddress[]
}

function isValidNodeAddress(entry: unknown): entry is HyperDHTNodeAddress {
  if (!entry || typeof entry !== 'object') {
    return false
  }
  const candidate = entry as { host?: unknown; port?: unknown }
  return (
    typeof candidate.host === 'string' &&
    candidate.host.length > 0 &&
    candidate.host.length <= 128 &&
    typeof candidate.port === 'number' &&
    Number.isInteger(candidate.port) &&
    candidate.port > 0 &&
    candidate.port <= 65_535
  )
}

export function sanitizeDhtNodes(nodes: readonly unknown[]): HyperDHTNodeAddress[] {
  const seen = new Set<string>()
  const out: HyperDHTNodeAddress[] = []
  for (const entry of nodes) {
    if (!isValidNodeAddress(entry)) {
      continue
    }
    const key = `${entry.host}:${entry.port}`
    if (seen.has(key)) {
      continue
    }
    seen.add(key)
    out.push({ host: entry.host, port: entry.port })
    if (out.length >= MAX_CACHED_DHT_NODES) {
      break
    }
  }
  return out
}

export async function readCachedDhtNodes(userDataPath: string): Promise<HyperDHTNodeAddress[]> {
  try {
    const raw = await readFile(join(userDataPath, DHT_NODES_CACHE_FILENAME), 'utf8')
    if (raw.length > MAX_CACHE_FILE_BYTES) {
      return []
    }
    const parsed = JSON.parse(raw) as Partial<CachedDhtNodesFile>
    if (parsed.v !== 1 || !Array.isArray(parsed.nodes)) {
      return []
    }
    return sanitizeDhtNodes(parsed.nodes)
  } catch {
    return []
  }
}

export async function writeCachedDhtNodes(
  userDataPath: string,
  nodes: readonly HyperDHTNodeAddress[]
): Promise<void> {
  const sanitized = sanitizeDhtNodes(nodes)
  if (sanitized.length === 0) {
    return
  }
  const target = join(userDataPath, DHT_NODES_CACHE_FILENAME)
  const temp = `${target}.${process.pid}.tmp`
  const payload: CachedDhtNodesFile = { v: 1, nodes: sanitized }
  try {
    await writeFile(temp, JSON.stringify(payload), { encoding: 'utf8', mode: 0o600 })
    await rename(temp, target)
  } catch {
    // Best-effort DHT cache persistence; never fail transport lifecycle.
  }
}

/** Parses an optional 32-byte blind-relay peer public key from hex (64 chars) or base64. */
export function parseRelayThroughKey(raw: string | undefined): Uint8Array | null {
  const trimmed = raw?.trim()
  if (!trimmed) {
    return null
  }
  if (/^[0-9a-fA-F]{64}$/.test(trimmed)) {
    return Uint8Array.from(Buffer.from(trimmed, 'hex'))
  }
  const decoded = Buffer.from(trimmed, 'base64')
  if (decoded.byteLength === 32) {
    return Uint8Array.from(decoded)
  }
  return null
}
