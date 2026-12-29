import * as http from "node:http";
import * as h2 from "node:http2";
import type { Socket } from "node:net";
import type { TlsOptions } from "node:tls";

import {
  RpcError,
  Status,
  manyInputs,
  selectFormat,
  manyOutputs,
  stringify,
  type Service,
  type Method,
  type Implementation,
  type Routing,
  type Context,
} from "./contract.js";
import {
  encodeMetadata,
  metadata,
  header,
  routeFrom,
  routeHeaders,
} from "./metadata.js";
import {
  Lifetime,
  positive,
  one,
  write,
  iterate,
  interruptible,
  cancelled,
} from "./lifecycle.js";
import {
  frame,
  frames,
  decode,
  encode,
  readBody,
  body,
  readRequest,
  httpStatus,
  dubboStatus,
  timeout,
  defaultLimit,
} from "./wire.js";

export interface ServerOptions {
  maxMessageBytes?: number;
  maxTimeoutMs?: number;
  maxConcurrentCalls?: number;
  /** Called before reading messages. Throw RpcError to reject the call. */
  authorize?: (context: Context) => void | Promise<void>;
  onError?: (cause: unknown, context: Context | undefined) => void;
}
export interface ListenOptions {
  host?: string;
  port?: number;
  protocol?: "http" | "http2";
  /** A TLS listener negotiates both HTTP/1.1 and HTTP/2 via ALPN. */
  tls?: TlsOptions;
}
type Request = http.IncomingMessage | h2.Http2ServerRequest;
type Response = http.ServerResponse | h2.Http2ServerResponse;
interface Route extends Routing {
  service: string;
  method: string;
  descriptor: Method;
  handle: (value: unknown, ctx: Context) => unknown;
}
function key(path: string, route: Routing) {
  return JSON.stringify([path, route.group, route.version]);
}
function grpcEnd(
  res: Response,
  trailers: Record<string, string>,
  error?: RpcError,
) {
  if (!res.headersSent && res instanceof h2.Http2ServerResponse)
    res.writeHead(200);
  res.addTrailers({
    ...trailers,
    "grpc-status": String(error?.code ?? 0),
    ...(error
      ? { "grpc-message": encodeURIComponent(error.message.toWellFormed()) }
      : {}),
  });
  res.end();
}
async function* messages(
  req: Request,
  m: Method,
  limit: number,
  signal: AbortSignal,
) {
  for await (const data of frames(
    req,
    header(req.headers, "grpc-encoding") ?? "identity",
    limit,
    Status.INVALID_ARGUMENT,
    signal,
  )) {
    yield decode(m.input, data, Status.INVALID_ARGUMENT);
  }
}

export class TripleServer {
  private readonly routes = new Map<string, Route>();
  private readonly listeners = new Set<
    http.Server | h2.Http2Server | h2.Http2SecureServer
  >();
  private readonly sockets = new Set<Socket>();
  private readonly sessions = new Set<h2.ServerHttp2Session>();
  private readonly calls = new Set<Lifetime>();
  private closing?: Promise<void>;
  private readonly limit: number;
  private readonly maxTime: number;
  private readonly capacity: number;
  constructor(private readonly options: ServerOptions = {}) {
    this.limit = positive(
      options.maxMessageBytes ?? defaultLimit,
      "maxMessageBytes",
    );
    this.maxTime = positive(options.maxTimeoutMs ?? 300000, "maxTimeoutMs");
    this.capacity = positive(
      options.maxConcurrentCalls ?? 1024,
      "maxConcurrentCalls",
    );
  }
  provide<S extends Service>(
    service: S,
    implementation: Implementation<S>,
    routing: Routing = {},
  ): this {
    routeHeaders(routing);
    const entries = new Map<string, Route>();
    for (const [local, descriptor] of Object.entries(service.methods)) {
      const method = descriptor.name ?? local;
      const id = key("/" + service.name + "/" + method, routing);
      const handler = implementation[local];
      if (this.routes.has(id)) throw new TypeError("Duplicate route " + id);
      if (typeof handler !== "function")
        throw new TypeError("Missing handler for " + local);
      entries.set(id, {
        ...routing,
        service: service.name,
        method,
        descriptor,
        handle: handler.bind(implementation) as Route["handle"],
      });
    }
    for (const [id, route] of entries) this.routes.set(id, route);
    return this;
  }
  async listen({
    host = "127.0.0.1",
    port = 0,
    protocol = "http2",
    tls,
  }: ListenOptions = {}): Promise<string> {
    if (this.closing) throw new Error("Server closed");
    const handler = (req: Request, res: Response) => {
      req.on("error", () => {});
      res.on("error", () => {});
      void this.dispatch(req, res).catch(() => res.destroy());
    };
    const server = tls
      ? h2.createSecureServer({ ...tls, allowHTTP1: true }, handler)
      : protocol === "http"
        ? http.createServer(handler)
        : h2.createServer({}, handler);
    server.on("connection", (socket: Socket) => {
      this.sockets.add(socket);
      socket.once("close", () => this.sockets.delete(socket));
    });
    server.on("session", (session: h2.ServerHttp2Session) => {
      this.sessions.add(session);
      session.once("close", () => this.sessions.delete(session));
    });
    this.listeners.add(server);
    try {
      await new Promise<void>((resolve, reject) => {
        const cleanup = () => {
          server.off("error", failed);
          server.off("close", closed);
          server.off("listening", ready);
        };
        const failed = (error: Error) => {
          cleanup();
          reject(error);
        };
        const closed = () => failed(new Error("Server closed during startup"));
        const ready = () => {
          cleanup();
          resolve();
        };
        server.once("error", failed);
        server.once("close", closed);
        server.once("listening", ready);
        server.listen(port, host);
      });
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("Missing TCP address");
      return (
        (tls ? "https://" : "http://") +
        (host.includes(":") ? "[" + host + "]" : host) +
        ":" +
        address.port
      );
    } catch (error) {
      this.listeners.delete(server);
      server.close();
      throw error;
    }
  }
  close(graceMs = 5000): Promise<void> {
    if (this.closing) return this.closing;
    if (graceMs !== 0) positive(graceMs, "graceMs");
    return (this.closing = this.shutdown(graceMs));
  }
  private async shutdown(graceMs: number) {
    const drained = Array.from(
      this.listeners,
      (s) => new Promise<void>((resolve) => s.close(() => resolve())),
    );
    for (const session of this.sessions) session.close();
    const force = () => {
      for (const life of this.calls) life.abort(cancelled());
      for (const session of this.sessions) session.destroy();
      for (const socket of this.sockets) socket.destroy();
    };
    const timer = setTimeout(force, graceMs);
    try {
      await Promise.all(drained);
    } finally {
      clearTimeout(timer);
      force();
      this.listeners.clear();
    }
  }
  private async dispatch(req: Request, res: Response) {
    const type =
      header(req.headers, "content-type")
        ?.split(";")[0]
        ?.trim()
        .toLowerCase() ?? "";
    const grpc =
      req.httpVersionMajor === 2 &&
      /^application\/grpc(?:\+[^;]+)?$/.test(type);
    let life: Lifetime | undefined;
    let context: Context | undefined;
    let status: number | undefined;
    const disconnect = () => life?.abort(cancelled());
    const begin = () => {
      if (res.headersSent) return;
      res.statusCode = 200;
      res.setHeader("content-type", type);
      if (grpc) res.setHeader("grpc-accept-encoding", "identity,gzip");
      for (const [k, v] of Object.entries(
        encodeMetadata(context?.headers ?? {}),
      ))
        res.setHeader(k, v);
    };
    try {
      if (req.method !== "POST") {
        status = 405;
        res.setHeader("allow", "POST");
        throw new RpcError(Status.UNIMPLEMENTED, "Expected POST");
      }
      if (this.closing)
        throw new RpcError(Status.UNAVAILABLE, "Server closing");
      if (this.calls.size >= this.capacity)
        throw new RpcError(Status.RESOURCE_EXHAUSTED, "Server at capacity");
      const routing = routeFrom(req.headers);
      const route = this.routes.get(key(req.url ?? "", routing));
      if (!route) {
        status = 404;
        throw new RpcError(Status.UNIMPLEMENTED, "Unknown service or method");
      }
      const format =
        type === "application/json" || type === "application/grpc+json"
          ? "json"
          : type === "application/proto" ||
              type === "application/grpc+proto" ||
              type === "application/grpc"
            ? "proto"
            : undefined;
      const m = format && selectFormat(route.descriptor, format);
      if (!m || (!grpc && type.startsWith("application/grpc"))) {
        status = 415;
        throw new RpcError(Status.UNIMPLEMENTED, "Unsupported content type");
      }
      if (!grpc && m.kind !== "unary") {
        status = 415;
        throw new RpcError(
          Status.UNIMPLEMENTED,
          "Streaming requires gRPC over HTTP/2",
        );
      }
      const encoding =
        header(req.headers, grpc ? "grpc-encoding" : "content-encoding") ??
        "identity";
      if (encoding !== "identity" && encoding !== "gzip") {
        status = 415;
        throw new RpcError(Status.UNIMPLEMENTED, "Unsupported compression");
      }
      const accepted =
        header(
          req.headers,
          grpc ? "grpc-accept-encoding" : "accept-encoding",
        ) ?? "";
      const compressed = accepted
        .split(",")
        .some((token) => token.trim() === "gzip");
      life = new Lifetime(
        timeout(
          header(req.headers, grpc ? "grpc-timeout" : "tri-service-timeout"),
          grpc,
          this.maxTime,
        ),
      );
      this.calls.add(life);
      const { signal, deadline } = life;
      req.once("aborted", disconnect);
      res.once("close", disconnect);
      context = {
        ...routing,
        method: route.method,
        format: m.input.format,
        service: route.service,
        metadata: metadata(req.headers),
        peer: req.socket.remoteAddress ?? "",
        headers: Object.create(null),
        trailers: Object.create(null),
        signal,
        deadline,
      };
      if (this.options.authorize)
        await interruptible(this.options.authorize(context), signal);
      const source = messages(req, m, this.limit, signal);
      const input = grpc
        ? manyInputs(m)
          ? source
          : await one(source, Status.INVALID_ARGUMENT)
        : readRequest(
            m,
            await readBody(
              req,
              encoding,
              this.limit,
              Status.INVALID_ARGUMENT,
              signal,
            ),
          );
      signal.throwIfAborted();
      const output = await interruptible(route.handle(input, context), signal);
      if (grpc) {
        if (compressed) res.setHeader("grpc-encoding", "gzip");
        const values = manyOutputs(m)
          ? (output as AsyncIterable<unknown>)
          : (async function* () {
              yield output;
            })();
        for await (const value of iterate(values, signal)) {
          const chunk = await frame(
            encode(m.output, value, Status.INTERNAL),
            compressed,
            this.limit,
          );
          signal.throwIfAborted();
          begin();
          await write(res, chunk, signal);
        }
        begin();
        grpcEnd(res, encodeMetadata(context.trailers));
      } else {
        const raw = encode(m.output, output, Status.INTERNAL);
        const data = await body(raw, compressed, this.limit);
        signal.throwIfAborted();
        const trailers = encodeMetadata(context.trailers, "trailer-");
        begin();
        if (data !== raw) res.setHeader("content-encoding", "gzip");
        for (const [k, v] of Object.entries(trailers)) res.setHeader(k, v);
        res.end(data);
      }
    } catch (cause) {
      const error =
        cause instanceof RpcError
          ? cause
          : new RpcError(Status.INTERNAL, "Internal server error");
      try {
        this.options.onError?.(cause, context);
      } catch {
        /* Logging is independent of delivery. */
      }
      if (res.destroyed || res.writableEnded) return;
      if (grpc) {
        if (!res.headersSent) {
          res.statusCode = 200;
          res.setHeader("content-type", type);
        }
        let trailers = {};
        try {
          trailers = encodeMetadata(context?.trailers ?? {});
        } catch {
          /* Omit malformed trailers. */
        }
        grpcEnd(res, trailers, error);
      } else {
        res.statusCode = status ?? httpStatus(error.code);
        res.setHeader("content-type", "application/json");
        res.end(
          stringify({
            status: dubboStatus(error.code),
            code: error.code,
            message: error.message,
          }),
        );
      }
    } finally {
      req.off("aborted", disconnect);
      res.off("close", disconnect);
      if (life) {
        this.calls.delete(life);
        life.dispose();
      }
      if (!req.readableEnded && !req.destroyed) req.resume();
    }
  }
}
export function createServer(options?: ServerOptions) {
  return new TripleServer(options);
}
