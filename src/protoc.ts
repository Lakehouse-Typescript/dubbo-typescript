#!/usr/bin/env node
import { buffer } from "node:stream/consumers";
import { compileProtoFiles } from "buffers-protocol";
import {
  decodeCodeGeneratorRequest,
  encodeCodeGeneratorResponse,
  fileDescriptorToProto,
} from "buffers-protocol/plugin";
import { generateBindings } from "./codegen.js";

try {
  const request = decodeCodeGeneratorRequest(await buffer(process.stdin));
  if (request.parameter)
    throw new Error("Unknown Dubbo plugin option " + request.parameter);
  if (!request.filesToGenerate.length)
    throw new Error("Expected a .proto file");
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
