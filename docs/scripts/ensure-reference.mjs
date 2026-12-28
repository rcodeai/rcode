import { existsSync, statSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const scriptDir = path.dirname(fileURLToPath(import.meta.url))
const repoRoot = path.resolve(scriptDir, '../..')
const targetFile = path.join(repoRoot, 'docs', '.vitepress', 'data', 'reference.json')
const force = process.argv.includes('--force')

if (!force && existsSync(targetFile) && statSync(targetFile).size > 0) {
  process.exit(0)
}

const result = spawnSync('cargo', ['rcode-docs'], {
  cwd: repoRoot,
  stdio: 'inherit',
  env: {
    ...process.env,
    CARGO_PROFILE_DEV_DEBUG: '0',
    CARGO_INCREMENTAL: '0',
  },
})

if (result.error) {
  console.error(`ensure-reference: failed to run cargo rcode-docs: ${result.error.message}`)
  process.exit(1)
}

process.exit(result.status ?? 1)
