import { gzip, gunzip } from "node:zlib";
import { promisify } from "node:util";
import type { Readable } from "node:stream";
import {
  RpcError,
  Status,
  parseJson,
  type Codec,
  type Method,
} from "./contract.js";
import { iterate } from "./lifecycle.js";

const compress = promisify(gzip),
  decompress = promisify(gunzip);
export const defaultLimit = 4 * 1024 * 1024;
export function bounded(size: number, limit: number) {
  if (size > limit)
    throw new RpcError(
      Status.RESOURCE_EXHAUSTED,
      "Message exceeds " + limit + " bytes",
    );
}
async function inflate(data: Buffer, limit: number, code: Status) {
  try {
    return await decompress(data, { maxOutputLength: limit });
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === "ERR_BUFFER_TOO_LARGE")
      throw new RpcError(
        Status.RESOURCE_EXHAUSTED,
        "Decompressed message exceeds limit",
      );
    throw new RpcError(code, "Invalid gzip message", { cause });
  }
}
export function encode(
  codec: Codec<unknown>,
  value: unknown,
  code: Status,
): Buffer {
  try {
    return Buffer.from(codec.encode(value));
  } catch (cause) {
    throw new RpcError(code, "Message encoding failed", { cause });
  }
}
export function decode(codec: Codec<unknown>, bytes: Uint8Array, code: Status) {
  try {
    return codec.decode(bytes);
  } catch (cause) {
    throw new RpcError(code, "Message decoding failed", { cause });
  }
}

export async function frame(data: Buffer, compressed: boolean, limit: number) {
  const payload = await body(data, compressed, limit);
  const result = Buffer.allocUnsafe(5 + payload.length);
  result[0] = Number(payload !== data);
  result.writeUInt32BE(payload.length, 1);
  payload.copy(result, 5);
  return result;
}

// Allocate once for each declared payload after validating the length. A chunk
// can start or end anywhere in a five-byte header or contain many messages.
export async function* frames(
  stream: Readable,
  encoding: string,
  limit: number,
  code: Status,
  signal: AbortSignal,
) {
  const prefix = Buffer.allocUnsafe(5);
  let used = 0;
  let payload: Buffer | undefined;
  for await (const chunk of iterate<Buffer>(
    stream.iterator({ destroyOnReturn: false }),
    signal,
  )) {
    let offset = 0;
    while (offset < chunk.length) {
      if (!payload) {
        const n = chunk.copy(prefix, used, offset, offset + 5 - used);
        offset += n;
        used += n;
        if (used < 5) continue;
        if (prefix[0] !== 0 && prefix[0] !== 1)
          throw new RpcError(code, "Invalid compression flag");
        if (prefix[0] === 1 && encoding !== "gzip")
          throw new RpcError(Status.UNIMPLEMENTED, "Expected gzip encoding");
        const length = prefix.readUInt32BE(1);
        bounded(length, limit);
        payload = Buffer.allocUnsafe(length);
        used = 0;
      }
      const n = chunk.copy(
        payload,
        used,
        offset,
        offset + payload.length - used,
      );
      used += n;
      offset += n;
      if (used === payload.length) {
        const message =
          prefix[0] === 1 ? await inflate(payload, limit, code) : payload;
        signal.throwIfAborted();
        yield message;
        payload = undefined;
        used = 0;
      }
    }
  }
  if (payload || used) throw new RpcError(code, "Truncated message");
}

export async function readBody(
  stream: Readable,
  encoding: string,
  limit: number,
  code: Status,
  signal: AbortSignal,
) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const data of iterate<Buffer>(
    stream.iterator({ destroyOnReturn: false }),
    signal,
  )) {
    size += data.length;
    bounded(size, limit);
    chunks.push(data);
  }
  const bytes = Buffer.concat(chunks, size);
  if (encoding === "gzip") return inflate(bytes, limit, code);
  if (encoding !== "identity")
    throw new RpcError(Status.UNIMPLEMENTED, "Unsupported content encoding");
  return bytes;
}
export async function body(bytes: Buffer, compressed: boolean, limit: number) {
  bounded(bytes.length, limit);
  // Gzip has an 18-byte envelope. Identity keeps small messages within the same limit.
  if (!compressed || bytes.length <= 18) return bytes;
  const data = await compress(bytes);
  return data.length < bytes.length ? data : bytes;
}
export function requestBody(m: Method, value: unknown) {
  const bytes = encode(m.input, value, Status.INVALID_ARGUMENT);
  if (m.input.format === "proto") return bytes;
  if (!m.positional)
    return Buffer.concat([Buffer.from("["), bytes, Buffer.from("]")]);
  if (!Array.isArray(value))
    throw new RpcError(
      Status.INVALID_ARGUMENT,
      "Expected positional arguments",
    );
  return bytes;
}
function whitespace(byte: number | undefined) {
  return byte === 32 || byte === 9 || byte === 10 || byte === 13;
}
export function readRequest(m: Method, bytes: Buffer) {
  if (m.input.format === "json") {
    let first = 0,
      last = bytes.length - 1;
    while (whitespace(bytes[first])) first++;
    while (whitespace(bytes[last])) last--;
    if (bytes[first] !== 91 || bytes[last] !== 93)
      throw new RpcError(
        Status.INVALID_ARGUMENT,
        "Expected a JSON argument array",
      );
    // Let the codec parse the single value directly. Re-serializing through JS numbers
    // would lose precision for unquoted int64 values and the sign of negative zero.
    if (!m.positional) bytes = bytes.subarray(first + 1, last);
  }
  return decode(m.input, bytes, Status.INVALID_ARGUMENT);
}
export function grpcTimeout(ms: number) {
  if (ms <= 99999999) return ms + "m";
  return Math.ceil(ms / 1000) + "S";
}
const units: Record<string, number> = {
  H: 3600000,
  M: 60000,
  S: 1000,
  m: 1,
  u: 0.001,
  n: 0.000001,
};
export function timeout(value: string | undefined, grpc: boolean, max: number) {
  if (value === undefined) return max;
  const valid = grpc ? /^[0-9]{1,8}[HMSmun]$/ : /^[0-9]+$/;
  if (!valid.test(value))
    throw new RpcError(Status.INVALID_ARGUMENT, "Invalid timeout");
  const ms = grpc
    ? Number(value.slice(0, -1)) * units[value.slice(-1)]!
    : Number(value);
  if (ms <= 0)
    throw new RpcError(Status.DEADLINE_EXCEEDED, "Deadline exceeded");
  return Math.min(Math.ceil(ms), max);
}
const httpCodes = [
  200, 499, 500, 400, 408, 404, 409, 403, 413, 412, 409, 400, 501, 500, 503,
  500, 401,
];
export function httpStatus(code: Status) {
  return httpCodes[code] ?? 500;
}
const dubboCodes = [
  20, 35, 70, 40, 31, 60, 70, 70, 40, 70, 70, 40, 60, 80, 35, 50, 70,
];
export function dubboStatus(code: Status) {
  return dubboCodes[code] ?? 80;
}
const statuses: Record<number, Status> = {
  400: 3,
  401: 16,
  403: 7,
  404: 12,
  408: 4,
  409: 10,
  412: 9,
  413: 8,
  415: 13,
  429: 14,
  431: 8,
  499: 1,
  500: 13,
  501: 12,
  502: 14,
  503: 14,
  504: 14,
};
export function fromHttp(status: number) {
  return statuses[status] ?? Status.UNKNOWN;
}
export function httpError(status: number, data: Buffer) {
  let message = "HTTP " + status;
  let code = fromHttp(status);
  try {
    const parsed = parseJson(data) as {
      message?: string;
      code?: number;
      status?: number;
    };
    if (typeof parsed.message === "string") message = parsed.message;
    if (parsed.status === 30 || parsed.status === 31)
      code = Status.DEADLINE_EXCEEDED;
    if (parsed.status === 60) code = Status.UNIMPLEMENTED;
    if (
      parsed.code &&
      Number.isInteger(parsed.code) &&
      parsed.code >= 1 &&
      parsed.code <= 16
    )
      code = parsed.code as Status;
  } catch {
    /* Gateways can return a plain HTTP error page. */
  }
  return new RpcError(code, message);
}
