import { relative, resolve } from "node:path"

const root = resolve(import.meta.dirname, "../..")
const registry = "https://npm.pkg.github.com"
const repository = "https://github.com/pattobrien/effect.git"

interface Manifest {
  name: string
  version: string
  repository?: unknown
  publishConfig?: Record<string, unknown>
}

export const forkName = (name: string) =>
  name === "effect" ? "@pattobrien/effect" : `@pattobrien/effect-${name.replace(/^@effect\//, "")}`

const beforePacking = (pkg: Manifest, dir: string): Manifest => {
  const version = process.env.FORK_VERSION
  if (version === undefined || !version.startsWith(`${pkg.version}-fork.`)) {
    throw new Error(`FORK_VERSION must be ${pkg.version}-fork.N, got ${version}`)
  }
  pkg.name = forkName(pkg.name)
  pkg.version = version
  pkg.repository = { type: "git", url: repository, directory: relative(root, dir) }
  pkg.publishConfig = { ...pkg.publishConfig, registry, provenance: false }
  return pkg
}

export const hooks = { beforePacking }
