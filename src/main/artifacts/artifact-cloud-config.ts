import { getAppEnvironment } from '../../shared/app-lifecycle/app-environment'

function isPackaged(): boolean {
  try {
    return getAppEnvironment().isPackaged()
  } catch {
    return false
  }
}

export function resolveArtifactCloudApiUrl(
  _override?: string,
  _env: NodeJS.ProcessEnv = process.env,
  _packaged = isPackaged()
): string {
  throw new Error('Orca Cloud artifact sharing is disabled in this build.')
}

export function allowsArtifactCloudAuthOverride(
  env: NodeJS.ProcessEnv = process.env,
  packaged = isPackaged()
): boolean {
  return env.NODE_ENV !== 'production' && !packaged
}
