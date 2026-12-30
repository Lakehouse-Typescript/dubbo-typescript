import { RpcError, Status, type Routing } from "./contract.js";

export type Metadata = Record<string, string | Uint8Array>;
export type Headers = Record<string, string | string[] | number | undefined>;
export function header(headers: Headers, key: string): string | undefined {
  const value = headers[key];
  return Array.isArray(value) ? value.join(", ") : value?.toString();
}
const reserved =
  /^(?:grpc-|tri-(?:protocol-version|service-(?:group|version|timeout))$|content-|trailer-|:|(?:accept|accept-encoding|connection|host|keep-alive|transfer-encoding|upgrade|te|trailer|date|user-agent)$)/;
const printable = /^[\x20-\x7e]+$/;
const binary =
  /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}(?:==)?|[A-Za-z0-9+/]{3}=?)?$/;

// Preserve scalar access to the first value. Only repeated keys need extra state.
const repeats = new WeakMap<Metadata, Map<string, readonly Uint8Array[]>>();

/** Read all values of a binary field in wire order. */
export function getBinaryMetadata(
  metadata: Metadata,
  name: string,
): readonly Uint8Array[] {
  const first = metadata[name];
  if (!(first instanceof Uint8Array)) return [];
  const values = repeats.get(metadata)?.get(name);
  return values?.[0] === first ? values.slice() : [first];
}

/** Replace a binary field. An empty list removes the field. */
export function setBinaryMetadata(
  metadata: Metadata,
  name: string,
  values: readonly Uint8Array[],
) {
  if (!/^[a-z0-9_.-]+-bin$/.test(name) || reserved.test(name))
    throw new TypeError("Invalid or reserved binary metadata key " + name);
  if (
    !Array.isArray(values) ||
    values.some((value) => !(value instanceof Uint8Array))
  )
    throw new TypeError("Expected binary metadata for " + name);
  if (values.length === 0) delete metadata[name];
  else metadata[name] = values[0]!;
  let fields = repeats.get(metadata);
  if (values.length > 1) {
    if (!fields) repeats.set(metadata, (fields = new Map()));
    fields.set(name, values.slice());
  } else fields?.delete(name);
}

export function encodeMetadata(
  metadata: Metadata,
  prefix = "",
): Record<string, string> {
  const result: Record<string, string> = Object.create(null);
  for (const [name, value] of Object.entries(metadata)) {
    if (!/^[a-z0-9_.-]+$/.test(name) || reserved.test(name))
      throw new TypeError("Invalid or reserved metadata key " + name);
    if (name.endsWith("-bin")) {
      if (!(value instanceof Uint8Array))
        throw new TypeError("Expected binary metadata for " + name);
      result[prefix + name] = getBinaryMetadata(metadata, name)
        .map((part) =>
          Buffer.from(part.buffer, part.byteOffset, part.byteLength)
            .toString("base64")
            .replace(/=+$/, ""),
        )
        .join(",");
    } else {
      if (
        typeof value !== "string" ||
        !printable.test(value) ||
        value.trim() !== value
      )
        throw new TypeError("Expected printable metadata for " + name);
      result[prefix + name] = value;
    }
  }
  return result;
}
export function metadata(
  headers: Headers,
  prefix = "",
  code: Status = Status.INVALID_ARGUMENT,
): Metadata {
  const result: Metadata = Object.create(null);
  for (const name of Object.keys(headers)) {
    if (!name.startsWith(prefix)) continue;
    const key = name.slice(prefix.length);
    if (!key || reserved.test(key)) continue;
    const value = header(headers, name);
    if (value === undefined) continue;
    if (!key.endsWith("-bin")) {
      result[key] = value;
      continue;
    }
    // HTTP/2 may coalesce repeated headers. Each component has its own padding.
    const values = value.split(",").map((part) => {
      const encoded = part.trim();
      if (!binary.test(encoded))
        throw new RpcError(code, "Malformed binary metadata for " + key);
      return Buffer.from(encoded, "base64");
    });
    setBinaryMetadata(result, key, values);
  }
  return result;
}
export function routeHeaders(route: Routing) {
  const result: Record<string, string> = {};
  for (const key of ["group", "version"] as const) {
    const value = route[key];
    if (value === undefined) continue;
    if (!printable.test(value) || value.trim() !== value || value.includes(","))
      throw new RpcError(Status.INVALID_ARGUMENT, "Invalid service " + key);
    result["tri-service-" + key] = value;
  }
  return result;
}
export function routeFrom(headers: Headers): Routing {
  const route: Routing = {};
  for (const key of ["group", "version"] as const) {
    const value = header(headers, "tri-service-" + key);
    if (value !== undefined) route[key] = value;
  }
  routeHeaders(route);
  return route;
}
