import type { Metadata } from "./metadata.js";

export const Status = {
  OK: 0,
  CANCELLED: 1,
  UNKNOWN: 2,
  INVALID_ARGUMENT: 3,
  DEADLINE_EXCEEDED: 4,
  NOT_FOUND: 5,
  ALREADY_EXISTS: 6,
  PERMISSION_DENIED: 7,
  RESOURCE_EXHAUSTED: 8,
  FAILED_PRECONDITION: 9,
  ABORTED: 10,
  OUT_OF_RANGE: 11,
  UNIMPLEMENTED: 12,
  INTERNAL: 13,
  UNAVAILABLE: 14,
  DATA_LOSS: 15,
  UNAUTHENTICATED: 16,
} as const;
export type Status = (typeof Status)[keyof typeof Status];

export class RpcError extends Error {
  override readonly name = "RpcError";
  constructor(
    readonly code: Status,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    if (!Number.isInteger(code) || code < 1 || code > 16)
      throw new RangeError("Expected an RPC error status from 1 to 16");
  }
}

export type MessageFormat = "proto" | "json";
export interface Codec<T> {
  readonly format: MessageFormat;
  readonly jsonCodec?: Codec<T>;
  encode(value: T): Uint8Array;
  decode(bytes: Uint8Array): T;
}

const decoder = new TextDecoder("utf-8", { fatal: true });
export function parseJson(bytes: Uint8Array): unknown {
  return JSON.parse(decoder.decode(bytes));
}
export function stringify(value: unknown): Buffer {
  const encoded = JSON.stringify(value);
  if (encoded === undefined) throw new TypeError("Expected a JSON value");
  return Buffer.from(encoded);
}

/** Supply a parser to validate and transform incoming JSON at the service boundary. */
export function json<T = unknown>(parse?: (value: unknown) => T): Codec<T> {
  return {
    format: "json",
    encode: stringify,
    decode(bytes) {
      const value = parseJson(bytes);
      return parse ? parse(value) : (value as T);
    },
  };
}

export function protobuf<T>(
  codec: Pick<Codec<T>, "encode" | "decode">,
): Codec<T> {
  return {
    format: "proto",
    encode: (value) => codec.encode(value),
    decode: (bytes) => codec.decode(bytes),
  };
}

export type Kind = "unary" | "serverStream" | "clientStream" | "bidi";
export interface Method<I = unknown, O = unknown, K extends Kind = Kind> {
  readonly input: Codec<I>;
  readonly output: Codec<O>;
  readonly kind: K;
  readonly name?: string;
  readonly idempotent?: boolean;
  /** HTTP JSON callers can supply a tuple of Java method arguments directly. */
  readonly positional?: boolean;
}
// Format selection is per call. Keep the shared descriptor immutable for concurrent requests.
export function selectFormat(
  method: Method,
  format?: MessageFormat,
): Method | undefined {
  if (format === undefined || method.input.format === format) return method;
  if (format === "json" && method.input.jsonCodec && method.output.jsonCodec) {
    return {
      ...method,
      input: method.input.jsonCodec,
      output: method.output.jsonCodec,
    };
  }
  return undefined;
}
export type MethodOptions = Pick<Method, "name" | "idempotent" | "positional">;
function method<K extends Kind>(kind: K) {
  return <I, O>(
    input: Codec<I>,
    output: Codec<O>,
    options: MethodOptions = {},
  ): Method<I, O, K> => {
    if (input.format !== output.format)
      throw new TypeError("Use matching input and output formats");
    if (options.positional && (kind !== "unary" || input.format !== "json"))
      throw new TypeError("Positional arguments require a JSON unary method");
    return Object.freeze({ ...options, input, output, kind });
  };
}
export const unary = method("unary");
export const serverStream = method("serverStream");
export const clientStream = method("clientStream");
export const bidi = method("bidi");

export type Methods = Readonly<Record<string, Method>>;
export interface Service<M extends Methods = Methods> {
  readonly name: string;
  readonly methods: M;
}
const identifier = /^[a-zA-Z_$][a-zA-Z0-9_$]*$/;
export function defineService<const M extends Methods>(
  name: string,
  methods: M,
): Service<M> {
  if (!name.split(".").every((part) => identifier.test(part)))
    throw new TypeError("Invalid service name");
  const names = new Set<string>();
  for (const [local, descriptor] of Object.entries(methods)) {
    const wire = descriptor.name ?? local;
    if (
      !identifier.test(local) ||
      !identifier.test(wire) ||
      local === "then" ||
      names.has(wire)
    )
      throw new TypeError("Invalid or duplicate RPC method " + wire);
    names.add(wire);
  }
  if (!names.size) throw new TypeError("Provide at least one method");
  return Object.freeze({ name, methods: Object.freeze({ ...methods }) });
}

export interface Routing {
  group?: string;
  version?: string;
}
export interface Invocation extends Routing {
  service: string;
  method: string;
}
export interface CallOptions {
  format?: MessageFormat;
  signal?: AbortSignal;
  timeoutMs?: number;
  metadata?: Metadata;
  onHeaders?: (metadata: Metadata) => void;
  onTrailers?: (metadata: Metadata) => void;
}
export interface Context extends Invocation {
  readonly format: MessageFormat;
  readonly signal: AbortSignal;
  readonly deadline: number;
  readonly metadata: Metadata;
  readonly peer: string;
  readonly headers: Metadata;
  readonly trailers: Metadata;
}
export type MethodInput<D extends Method> = D["kind"] extends "bidi" | "clientStream"
  ? AsyncIterable<ReturnType<D["input"]["decode"]>>
  : ReturnType<D["input"]["decode"]>;
export type MethodOutput<D extends Method> = ReturnType<D["output"]["decode"]>;
type Streaming = "bidi" | "serverStream";
export type Client<S extends Service> = {
  readonly [P in keyof S["methods"]]: (
    request: MethodInput<S["methods"][P]>,
    options?: CallOptions,
  ) => S["methods"][P]["kind"] extends Streaming
    ? AsyncIterable<MethodOutput<S["methods"][P]>>
    : Promise<MethodOutput<S["methods"][P]>>;
};
export type MethodResult<D extends Method> = D["kind"] extends Streaming
  ? AsyncIterable<MethodOutput<D>>
  : MethodOutput<D>;
export type Implementation<S extends Service> = {
  [P in keyof S["methods"]]: (
    request: MethodInput<S["methods"][P]>,
    context: Context,
  ) => MethodResult<S["methods"][P]> | Promise<MethodResult<S["methods"][P]>>;
};
export function manyInputs(m: Method) {
  return m.kind === "clientStream" || m.kind === "bidi";
}
export function manyOutputs(m: Method) {
  return m.kind === "serverStream" || m.kind === "bidi";
}
