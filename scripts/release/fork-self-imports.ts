import { parseSync } from "@babel/core"
import { readdirSync, readFileSync, writeFileSync } from "node:fs"
import { join } from "node:path"

const SOURCE_FILE = /\.[cm]?[jt]s$/
const SOURCE_DIRECTORIES = ["src", "dist"]

interface Specifier {
  readonly start: number
  readonly end: number
  readonly value: string
}

export interface SelfImport {
  readonly file: string
  readonly line: number
  readonly specifier: string
}

export interface Rewritten {
  readonly path: string
  readonly imports: ReadonlyArray<SelfImport>
}

const isNode = (value: unknown): value is Record<string, unknown> & { type: string } =>
  typeof value === "object" && value !== null && "type" in value && typeof value.type === "string"

const stringLiteral = (value: unknown): Specifier | undefined =>
  isNode(value) && value.type === "StringLiteral" && typeof value.value === "string" &&
    typeof value.start === "number" && typeof value.end === "number"
    ? { start: value.start, end: value.end, value: value.value }
    : undefined

const moduleSpecifier = (node: Record<string, unknown> & { type: string }): Specifier | undefined => {
  switch (node.type) {
    case "ImportDeclaration":
    case "ExportNamedDeclaration":
    case "ExportAllDeclaration":
    case "ImportExpression":
      return stringLiteral(node.source)
    case "TSImportType":
      return stringLiteral(node.source) ?? stringLiteral(node.argument) ??
        (isNode(node.argument) ? stringLiteral(node.argument.literal) : undefined)
    case "TSExternalModuleReference":
      return stringLiteral(node.expression)
    case "TSModuleDeclaration":
      return stringLiteral(node.id)
    default:
      return undefined
  }
}

const moduleSpecifiers = (root: unknown): Array<Specifier> => {
  const found: Array<Specifier> = []
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      value.forEach(visit)
      return
    }
    if (!isNode(value)) return
    const specifier = moduleSpecifier(value)
    if (specifier !== undefined) found.push(specifier)
    for (const key in value) {
      if (key !== "loc") visit(value[key])
    }
  }
  visit(root)
  return found
}

const lineOf = (code: string, offset: number) => code.slice(0, offset).split("\n").length

const selfSpecifiers = (code: string, filename: string, name: string): Array<Specifier> => {
  if (!code.includes(name)) return []
  const ast = parseSync(code, {
    filename,
    configFile: false,
    babelrc: false,
    sourceType: "module",
    parserOpts: { plugins: filename.endsWith("ts") ? [["typescript", { dts: /\.d\.[cm]?ts$/.test(filename) }]] : [] }
  })
  return moduleSpecifiers(ast?.program).filter(({ value }) => value === name || value.startsWith(`${name}/`))
}

const sourceFiles = (directory: string): Array<string> =>
  SOURCE_DIRECTORIES.flatMap((source) =>
    readdirSync(join(directory, source), { recursive: true, encoding: "utf8" })
      .filter((file) => SOURCE_FILE.test(file))
      .map((file) => join(source, file))
  )

export const selfImports = (directory: string, name: string): Array<SelfImport> =>
  sourceFiles(directory).flatMap((file) => {
    const code = readFileSync(join(directory, file), "utf8")
    return selfSpecifiers(code, file, name).map(({ start, value }) => ({
      file,
      line: lineOf(code, start),
      specifier: value
    }))
  })

export const rewriteSelfImports = (directory: string, name: string, forkName: string): Array<Rewritten> =>
  sourceFiles(directory).flatMap((file) => {
    const path = join(directory, file)
    const original = readFileSync(path, "utf8")
    const specifiers = selfSpecifiers(original, file, name)
    if (specifiers.length === 0) return []
    const forked = specifiers
      .toSorted((a, b) => b.start - a.start)
      .reduce(
        (code, { start, end, value }) =>
          `${code.slice(0, start + 1)}${forkName}${value.slice(name.length)}${code.slice(end - 1)}`,
        original
      )
    writeFileSync(path, forked)
    return [{
      path,
      imports: specifiers.map(({ start, value }) => ({ file, line: lineOf(original, start), specifier: value }))
    }]
  })
