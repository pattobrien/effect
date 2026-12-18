import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { forkName } from "./fork-hooks.ts"
import { rewriteSelfImports, selfImports } from "./fork-self-imports.ts"

const root = resolve(import.meta.dirname, "../..")
const packages = ["packages/effect", "packages/platform/node"]

for (const directory of packages) {
  const path = resolve(root, directory)
  const { name } = JSON.parse(readFileSync(resolve(path, "package.json"), "utf8")) as { name: string }
  const rewritten = rewriteSelfImports(path, name, forkName(name))
  const count = rewritten.reduce((total, file) => total + file.imports.length, 0)
  console.log(`${name}: rewrote ${count} self-imports in ${rewritten.length} files`)
  const surviving = selfImports(path, name)
  if (surviving.length > 0) {
    throw new Error(
      `Self-imports of ${name} remain:\n${surviving.map(({ file, line }) => `${directory}/${file}:${line}`).join("\n")}`
    )
  }
}
