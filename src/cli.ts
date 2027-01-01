#!/usr/bin/env node
import { createRequire } from "node:module";
import { mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, relative, resolve, sep } from "node:path";
import { parseArgs } from "node:util";
import type { ProtoFile } from "buffers-protocol";

const help = `Usage: dubbo-typescript generate [-I proto-root] [-o output-dir] service.proto ...

Generate TypeScript message codecs and Dubbo service definitions.
  -I, --proto-path   Import directory (repeatable)
  -o, --out-dir      Output directory (defaults to the working directory)
  -h, --help         Display usage
  --version          Print the installed version

Example:
  dubbo-typescript generate -I proto -o generated greeter.proto

Install buffers-protocol alongside dubbo-typescript to enable generation.
`;

function inside(root: string, path: string) {
  const name = relative(root, path);
  return name !== ".." && !name.startsWith(".." + sep) && !isAbsolute(name);
}
async function locate(name: string, roots: string[]) {
  for (const root of roots) {
    const path = resolve(root, name);
    if (!inside(root, path)) continue;
    try {
      if ((await stat(path)).isFile()) return path;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  }
  return undefined;
}
async function main() {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as {
      version: string;
    };
    console.log(version);
    return;
  }
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: "boolean", short: "h" },
      "proto-path": { type: "string", short: "I", multiple: true },
      "out-dir": { type: "string", short: "o" },
    },
  });
  if (values.help) {
    process.stdout.write(help);
    return;
  }
  if (positionals.shift() !== "generate" || !positionals.length)
    throw new Error(help);
  const {
    parseProto,
    compileProtoFilesWithDiagnostics,
    getWellKnownProtoSource,
  } = await import("buffers-protocol");
  const { generateBindings } = await import("./codegen.js");
  const roots = [...(values["proto-path"] ?? []), process.cwd()].map((root) =>
    resolve(root),
  );
  const out = resolve(values["out-dir"] ?? ".");
  const files = new Map<string, ProtoFile>();
  const pending = new Map<string, string>();
  const inputs: string[] = [];
  for (const input of positionals) {
    const path = await locate(input, [...roots, dirname(resolve(input))]);
    if (!path) throw new Error("Missing input file " + input);
    const root = roots.find((root) => inside(root, path)) ?? dirname(path);
    if (!roots.includes(root)) roots.push(root);
    const name = relative(root, path).split(sep).join("/");
    if (pending.has(name) && pending.get(name) !== path)
      throw new Error("Conflicting input paths for " + name);
    pending.set(name, path);
    inputs.push(name);
  }
  // Map iteration includes imports discovered while walking the current file.
  for (const [name, path] of pending) {
    const source = parseProto(await readFile(path, "utf8"), name);
    files.set(name, source);
    for (const dep of source.imports) {
      if (getWellKnownProtoSource(dep.path) !== undefined) continue;
      if (
        isAbsolute(dep.path) ||
        dep.path.includes("\\") ||
        dep.path.split("/").some((s) => s === ".." || s === "." || !s)
      )
        throw new Error("Invalid import " + dep.path + " in " + name);
      const imported = await locate(dep.path, [...roots, dirname(path)]);
      if (!imported) {
        if (dep.modifier === "weak") continue;
        throw new Error("Missing import " + dep.path + " in " + name);
      }
      if (pending.has(dep.path) && pending.get(dep.path) !== imported)
        throw new Error("Conflicting import paths for " + dep.path);
      pending.set(dep.path, imported);
    }
  }
  const { schema, warnings } = compileProtoFilesWithDiagnostics([
    ...files.values(),
  ]);
  for (const warning of warnings) console.error(warning.message);
  for (const file of generateBindings(schema, { files: inputs })) {
    const target = resolve(out, file.name);
    if (!inside(out, target))
      throw new Error("Invalid output path " + file.name);
    await mkdir(dirname(target), { recursive: true });
    await writeFile(target, file.content);
  }
}
main().catch((error: unknown) => {
  console.error(
    (error as NodeJS.ErrnoException).code === "ERR_MODULE_NOT_FOUND"
      ? "Install buffers-protocol to generate services."
      : error instanceof Error
        ? error.message
        : String(error),
  );
  if (
    error instanceof Error &&
    "code" in error &&
    error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION"
  ) {
    console.error("Run dubbo-typescript --help for usage.");
  }
  process.exitCode = 1;
});
