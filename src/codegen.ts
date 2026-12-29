import { posix } from "node:path";
import {
  compileProtoFiles,
  parseProto,
  generateTypeScript,
  decodeMessage,
  getWellKnownProtoSource,
  type SchemaDescriptor,
  type FileDescriptor,
  type MethodDescriptor,
  type GeneratedTypeScriptFile,
} from "buffers-protocol";

export interface BindingOptions {
  /** Limit service generation to these source files, including imported message codecs automatically. */
  files?: readonly string[];
}

let descriptorSchema: SchemaDescriptor | undefined;
function idempotent(method: MethodDescriptor): boolean {
  if (method.clientStreaming || method.serverStreaming) return false;
  for (const option of method.options) {
    if (option.name === "idempotency_level") {
      const value = option.value;
      return (
        typeof value === "object" &&
        "identifier" in value &&
        (value.identifier === "IDEMPOTENT" ||
          value.identifier === "NO_SIDE_EFFECTS")
      );
    }
    // protoc supplies binary MethodOptions. Use the same descriptor as the compiler.
    if (option.rawOptionsBytes) {
      const file = "google/protobuf/descriptor.proto";
      descriptorSchema ??= compileProtoFiles([
        parseProto(getWellKnownProtoSource(file)!, file),
      ]);
      const level = decodeMessage(
        descriptorSchema,
        "google.protobuf.MethodOptions",
        option.rawOptionsBytes,
      ).idempotencyLevel;
      return level === 1 || level === 2;
    }
  }
  return false;
}

function localName(file: FileDescriptor, fullName: string) {
  return file.packageName
    ? fullName.slice(file.packageName.length + 1)
    : fullName;
}

// The message generator escapes TypeScript keywords in each part of a nested name.
const reserved = new Set(
  `abstract accessor any assert asserts async await bigint boolean break case catch class const constructor continue debugger declare default delete do else enum export extends false finally for from function get global globalThis if implements import in infer instanceof interface is keyof let module namespace never new null number object of out package private protected public readonly require return satisfies set static string super switch symbol this throw true try type typeof undefined unique unknown using var void while with yield`.split(
    " ",
  ),
);
function symbol(name: string) {
  return name
    .split(".")
    .map((part) => (reserved.has(part) ? "$" + part : part))
    .join("_");
}
function claim(used: Set<string>, base: string) {
  let name = base;
  for (let n = 2; used.has(name); n++) name = base + "_" + n;
  used.add(name);
  return name;
}

interface Reference {
  file: string;
  name: string;
}
function messageReferences(schema: SchemaDescriptor) {
  const known = new Set<string>();
  for (const file of schema.files.values()) {
    if (file.name.startsWith("google/protobuf/")) {
      for (const fullName of [
        ...file.messages.keys(),
        ...file.enums.keys(),
      ].sort())
        claim(known, "_wkt_" + symbol(fullName));
    }
  }
  const refs = new Map<string, Reference>();
  for (const file of schema.files.values()) {
    const used = new Set(known);
    for (const fullName of [
      ...file.messages.keys(),
      ...file.enums.keys(),
    ].sort()) {
      const name = claim(used, symbol(localName(file, fullName)));
      if (file.messages.has(fullName))
        refs.set(fullName, { file: file.name, name });
    }
  }
  return refs;
}
function renderServices(
  file: FileDescriptor,
  refs: Map<string, Reference>,
  outputs: Map<string, GeneratedTypeScriptFile>,
): GeneratedTypeScriptFile {
  const moduleName = file.name.replace(/\.proto$/, "_dubbo.ts");
  const imports = new Map<string, string>();
  function codec(fullName: string) {
    const ref = refs.get(fullName);
    if (!ref) throw new Error("Missing message " + fullName);
    const output = outputs.get(ref.file);
    if (
      !output ||
      !output.content.includes("export const " + ref.name + " = {")
    )
      throw new Error(
        "Cannot resolve generated codec for " + fullName + " in " + ref.file,
      );
    const path = posix.relative(
      posix.dirname(moduleName),
      output.name.replace(/\.ts$/, ".js"),
    );
    const specifier = path.startsWith("../") ? path : "./" + path;
    const alias = imports.get(specifier) ?? "$pb" + imports.size;
    imports.set(specifier, alias);
    return `$message(${JSON.stringify(fullName)}, ${alias}.${ref.name})`;
  }
  const services: string[] = [];
  for (const service of file.services.values()) {
    if (!service.methods.length) continue;
    const used = new Set(["then", "__proto__"]);
    const exportName = symbol(localName(file, service.fullName));
    services.push(
      "",
      `export const ${exportName} = $rpc.defineService(${JSON.stringify(service.fullName)}, {`,
    );
    for (const method of service.methods) {
      const kind = method.clientStreaming
        ? method.serverStreaming
          ? "bidi"
          : "clientStream"
        : method.serverStreaming
          ? "serverStream"
          : "unary";
      const local = claim(
        used,
        method.name[0]!.toLowerCase() + method.name.slice(1),
      );
      const options = {
        name: method.name,
        ...(idempotent(method) ? { idempotent: true } : {}),
      };
      services.push(
        `  ${JSON.stringify(local)}: $rpc.${kind}(`,
        `    ${codec(method.inputType)},`,
        `    ${codec(method.outputType)},`,
        `    ${JSON.stringify(options)},`,
        "  ),",
      );
    }
    services.push("});");
  }
  return {
    name: moduleName,
    content: [
      "// Generated by dubbo-typescript. Edit the source schema to regenerate.",
      'import * as $rpc from "dubbo-typescript";',
      'import { protoMessage as $message } from "dubbo-typescript/protobuf";',
      ...Array.from(
        imports,
        ([path, alias]) =>
          "import * as " + alias + " from " + JSON.stringify(path) + ";",
      ),
      ...services,
      "",
    ].join("\n"),
  };
}

/** Produce matching message and Triple service modules for a linked schema. */
export function generateBindings(
  schema: SchemaDescriptor,
  options: BindingOptions = {},
): readonly GeneratedTypeScriptFile[] {
  const roots =
    options.files ??
    [...schema.files.keys()].filter(
      (name) => !name.startsWith("google/protobuf/"),
    );
  const selected = new Set<string>();
  const services: FileDescriptor[] = [];
  const refs = messageReferences(schema);
  function include(name: string) {
    if (selected.has(name)) return;
    const file = schema.files.get(name);
    if (!file) throw new Error("Unknown schema file " + name);
    if (
      !name.endsWith(".proto") ||
      name.includes("\\") ||
      name.includes(":") ||
      name.split("/").some((p) => !p || p === "." || p === "..")
    )
      throw new Error("Expected a relative .proto path: " + name);
    selected.add(name);
    for (const dep of file.imports) {
      if (
        dep.modifier === "option" ||
        dep.path.startsWith("google/protobuf/") ||
        (dep.modifier === "weak" && !schema.files.has(dep.path))
      )
        continue;
      include(dep.path);
    }
  }
  for (const name of new Set(roots)) {
    include(name);
    const file = schema.files.get(name)!;
    if (![...file.services.values()].some((service) => service.methods.length))
      continue;
    services.push(file);
    for (const service of file.services.values())
      for (const method of service.methods) {
        for (const type of [method.inputType, method.outputType]) {
          const ref = refs.get(type);
          if (ref) include(ref.file);
        }
      }
  }
  const names = [...selected].sort();
  const generated = generateTypeScript(schema, { files: names });
  const outputs = new Map(names.map((name, i) => [name, generated[i]!]));
  return [
    ...generated,
    ...services.map((file) => renderServices(file, refs, outputs)),
  ].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}
