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
      result[prefix + name] = Buffer.from(value).toString("base64");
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
export function metadata(headers: Headers, prefix = ""): Metadata {
  const result: Metadata = Object.create(null);
  for (const name of Object.keys(headers)) {
    if (!name.startsWith(prefix)) continue;
    const key = name.slice(prefix.length);
    if (!key || reserved.test(key)) continue;
    const value = header(headers, name);
    if (value !== undefined)
      result[key] = key.endsWith("-bin") ? Buffer.from(value, "base64") : value;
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
