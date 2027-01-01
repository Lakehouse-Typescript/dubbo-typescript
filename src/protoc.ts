#!/usr/bin/env node
import { createRequire } from "node:module";
import { buffer } from "node:stream/consumers";

const args = process.argv.slice(2);
if (args.length === 0) {
  await generate();
} else if (args.length === 1 && (args[0] === "--help" || args[0] === "-h")) {
  console.log(`Usage: protoc-gen-dubbo-ts [--help | --version]

Read a binary CodeGeneratorRequest from stdin and write a CodeGeneratorResponse to stdout.

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  protoc --dubbo-ts_out=generated orders.proto`);
} else if (args.length === 1 && args[0] === "--version") {
  const { version } = createRequire(import.meta.url)("../package.json") as {
    version: string;
  };
  console.log(version);
} else {
  console.error(
    "Unexpected arguments. Run protoc-gen-dubbo-ts --help for usage.",
  );
  process.exitCode = 1;
}

async function generate() {
  const { compileProtoFiles } = await import("buffers-protocol");
  const {
    decodeCodeGeneratorRequest,
    encodeCodeGeneratorResponse,
    fileDescriptorToProto,
  } = await import("buffers-protocol/plugin");
  const { generateBindings } = await import("./codegen.js");
  try {
    const request = decodeCodeGeneratorRequest(await buffer(process.stdin));
    if (request.parameter) {
      throw new Error("Unknown Dubbo plugin option " + request.parameter);
    }
    if (!request.filesToGenerate.length) {
      throw new Error("Expected a .proto file");
    }
    const descriptors = new Map(
      [...request.protoFiles, ...request.sourceFileDescriptors].map((d) => [
        d.name,
        d,
      ]),
    );
    const schema = compileProtoFiles(
      Array.from(descriptors.values(), fileDescriptorToProto),
    );
    const files = generateBindings(schema, { files: request.filesToGenerate });
    process.stdout.write(encodeCodeGeneratorResponse(files));
  } catch (error) {
    process.stdout.write(
      encodeCodeGeneratorResponse(
        [],
        error instanceof Error ? error.message : String(error),
      ),
    );
  }
}
