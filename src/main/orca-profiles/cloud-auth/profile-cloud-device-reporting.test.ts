import { expect, it } from 'vitest'
import { getOrcaCloudAuthConfig } from './profile-cloud-auth-config'

it('never configures cloud device reporting in this fork', () => {
  expect(getOrcaCloudAuthConfig()).toEqual({
    configured: false,
    setupMessage: 'Orca Cloud is disabled in this build.'
  })
})
