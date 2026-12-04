// The CLI version each model on Orca's list needs, read from Orca's repo at most hourly.

import { z } from 'zod'
import { lazyZodSchema } from '../../shared/schema/lazy-zod-schema'
import { compareAppVersions } from '../../shared/app-lifecycle/identity/app-version'
import type {
  AgentCliModelRequirement,
  AgentCliUpdateAgent
} from '../../shared/agent-launch/installation/agent-cli-update'
import bundled from './agent-cli-model-requirements.json'

// Agents an older app doesn't know are kept here and skipped on lookup, so the file can grow.
const listSchema = lazyZodSchema(() =>
  z.object({
    models: z.array(
      z.object({
        agent: z.string(),
        id: z.string().min(1),
        name: z.string().min(1),
        minVersion: z.string().regex(/^\d+\.\d+\.\d+$/)
      })
    )
  })
)
export type AgentCliModelRequirementList = z.infer<typeof listSchema>

const BUNDLED_LIST = listSchema.parse(bundled)

/** Uses bundled model requirements only (no remote GitHub polling in this fork). */
async function currentList(): Promise<AgentCliModelRequirementList> {
  return BUNDLED_LIST
}

/** Models `installed` is too old for that `latest` brings, in list order (newest first). */
export function modelsNeedingCliUpdate(
  list: AgentCliModelRequirementList,
  agent: AgentCliUpdateAgent,
  installed: string,
  latest: string
): AgentCliModelRequirement[] {
  return list.models
    .filter(
      (model) =>
        model.agent === agent &&
        compareAppVersions(installed, model.minVersion) < 0 &&
        compareAppVersions(latest, model.minVersion) >= 0
    )
    .map(({ id, name, minVersion }) => ({ id, name, minVersion }))
}

export async function readModelsNeedingCliUpdate(
  agent: AgentCliUpdateAgent,
  installed: string,
  latest: string
): Promise<AgentCliModelRequirement[]> {
  return modelsNeedingCliUpdate(await currentList(), agent, installed, latest)
}
