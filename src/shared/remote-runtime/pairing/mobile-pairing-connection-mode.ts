export type MobilePairingConnectionMode = 'automatic' | 'local-only'

/** Holepunch P2P works without any cloud sign-in, so automatic (LAN + P2P) is available by default. */
export function resolveMobilePairingConnectionMode(
  saved: MobilePairingConnectionMode | null | undefined,
  _context: { signedIn: boolean }
): MobilePairingConnectionMode {
  return saved === 'local-only' ? 'local-only' : 'automatic'
}

/** Automatic mode uses Holepunch P2P and requires no Orca Cloud account. */
export function effectiveMobilePairingConnectionMode(args: {
  preferred: MobilePairingConnectionMode
  signedIn: boolean
}): MobilePairingConnectionMode {
  return args.preferred
}

/** Both local-only and automatic (LAN + P2P) QR offers can be minted without signing in. */
export function canMintMobilePairingOffer(_args: {
  connectionMode: MobilePairingConnectionMode
  signedIn: boolean
}): boolean {
  return true
}
