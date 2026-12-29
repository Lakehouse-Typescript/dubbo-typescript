import {
  defaultRegistry,
  parseMessageJson,
  stringifyMessage,
} from "buffers-protocol/runtime";
import { type Codec, protobuf } from "./contract.js";

const utf8 = new TextDecoder("utf-8", { fatal: true });

/** Bind a generated binary codec to its registered ProtoJSON schema. */
export function protoMessage<T extends object>(
  name: string,
  codec: Pick<Codec<T>, "encode" | "decode">,
): Codec<T> {
  const descriptor = defaultRegistry.messages.get(name);
  if (!descriptor) throw new TypeError("Unknown Protobuf message " + name);
  return {
    ...protobuf(codec),
    jsonCodec: {
      format: "json",
      encode: (value) =>
        Buffer.from(stringifyMessage(defaultRegistry, descriptor, value)),
      decode: (bytes) =>
        parseMessageJson(defaultRegistry, descriptor, utf8.decode(bytes)) as T,
    },
  };
}
