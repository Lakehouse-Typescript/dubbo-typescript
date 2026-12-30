import * as http from "node:http";
import * as https from "node:https";
import * as h2 from "node:http2";
import type { ConnectionOptions } from "node:tls";
import { once } from "node:events";
import {
  RpcError,
  Status,
  manyInputs,
  manyOutputs,
  type Method,
  type CallOptions,
} from "./contract.js";
import { type Headers, header, metadata } from "./metadata.js";
import { type Lifetime, iterate, write, interruptible } from "./lifecycle.js";
import {
  body,
  requestBody,
  readBody,
  decode,
  encode,
  frames,
  frame,
  fromHttp,
  grpcTimeout,
  httpError,
} from "./wire.js";

export type Transport = "grpc" | "http" | "http2";
export type ClientTLS = Pick<
  ConnectionOptions,
  "ca" | "cert" | "key" | "servername" | "minVersion" | "passphrase"
>;
export interface Attempt {
  url: string;
  path: string;
  headers: Record<string, string>;
  method: Method;
  input: unknown;
  life: Lifetime;
  options: CallOptions;
  limit: number;
  gzip: boolean;
  transport: Transport;
}
function mediaType(headers: Headers) {
  return header(headers, "content-type")?.split(";")[0]?.trim().toLowerCase();
}
function notify(
  callback: CallOptions["onHeaders"],
  headers: Headers,
  prefix = "",
) {
  if (!callback) return;
  const values = metadata(headers, prefix, Status.DATA_LOSS);
  try {
    callback(values);
  } catch (cause) {
    throw new RpcError(Status.INTERNAL, "Metadata callback failed", { cause });
  }
}
function checkStatus(headers: Headers) {
  const raw = header(headers, "grpc-status");
  if (raw === "0") return;
  if (!raw || !/^([1-9]|1[0-6])$/.test(raw))
    throw new RpcError(Status.UNKNOWN, "Missing or invalid grpc-status");
  let message = header(headers, "grpc-message") ?? "RPC failed";
  try {
    message = decodeURIComponent(message);
  } catch {
    /* Keep the original status text. */
  }
  throw new RpcError(Number(raw) as Status, message);
}
async function send(
  stream: h2.ClientHttp2Stream,
  call: Attempt,
  signal: AbortSignal,
) {
  const { method, input, limit, gzip } = call;
  const values = manyInputs(method)
    ? (input as AsyncIterable<unknown>)
    : (async function* () {
        yield input;
      })();
  for await (const value of iterate(values, signal)) {
    const bytes = await frame(
      encode(method.input, value, Status.INVALID_ARGUMENT),
      gzip,
      limit,
    );
    signal.throwIfAborted();
    await write(stream, bytes, signal);
  }
  stream.end();
}

export class Connections {
  private readonly sessions = new Map<string, h2.ClientHttp2Session>();
  private readonly all = new Set<h2.ClientHttp2Session>();
  private readonly httpAgent = new http.Agent({
    keepAlive: true,
    maxFreeSockets: 8,
  });
  private readonly httpsAgent: https.Agent;
  constructor(private readonly tls: ClientTLS) {
    this.httpsAgent = new https.Agent({
      ...tls,
      keepAlive: true,
      maxFreeSockets: 8,
    });
  }
  private session(url: string) {
    const current = this.sessions.get(url);
    if (current && !current.closed && !current.destroyed) return current;
    const session = h2.connect(url, url.startsWith("https:") ? this.tls : {});
    const forget = () => {
      if (this.sessions.get(url) === session) this.sessions.delete(url);
    };
    session.on("error", forget);
    session.on("goaway", () => {
      forget();
      session.close();
    });
    session.once("close", () => {
      forget();
      this.all.delete(session);
    });
    session.setTimeout(60000, () => session.close());
    this.all.add(session);
    this.sessions.set(url, session);
    return session;
  }
  close() {
    for (const session of this.all) session.destroy();
    this.httpAgent.destroy();
    this.httpsAgent.destroy();
  }
  async *request(call: Attempt) {
    const {
      method,
      life,
      options,
      url,
      path,
      headers,
      limit,
      gzip,
      transport,
    } = call;
    const { signal } = life;
    const grpc = transport === "grpc";
    const type =
      (grpc ? "application/grpc+" : "application/") + method.input.format;
    headers["content-type"] = type;
    let payload: Buffer | undefined;
    if (grpc) {
      headers.te = "trailers";
      headers["grpc-timeout"] = grpcTimeout(life.remaining());
      headers["grpc-accept-encoding"] = "identity,gzip";
      if (gzip) headers["grpc-encoding"] = "gzip";
    } else {
      if (method.kind !== "unary")
        throw new RpcError(
          Status.UNIMPLEMENTED,
          "Streaming requires the grpc transport",
        );
      const raw = requestBody(method, call.input);
      payload = await body(raw, gzip, limit);
      headers["tri-protocol-version"] = "1";
      headers["tri-service-timeout"] = String(life.remaining());
      headers.accept = type;
      headers["accept-encoding"] = "identity,gzip";
      headers["content-length"] = String(payload.length);
      if (payload !== raw) headers["content-encoding"] = "gzip";
    }
    let cleanup = () => {};
    let sendError: unknown;
    const upload = new AbortController();
    try {
      let response: Headers;
      let trailers: Headers = {};
      let stream: h2.ClientHttp2Stream | http.IncomingMessage;
      let status: number;
      if (transport === "http") {
        const secure = url.startsWith("https:");
        const req = (secure ? https : http).request(url + path, {
          method: "POST",
          headers,
          agent: secure ? this.httpsAgent : this.httpAgent,
          signal,
        });
        cleanup = () => {
          req.destroy();
        };
        req.on("error", () => {});
        const received = once(req, "response");
        req.end(payload);
        const [incoming] = (await interruptible(received, signal)) as [
          http.IncomingMessage,
        ];
        stream = incoming;
        response = incoming.headers;
        status = incoming.statusCode ?? 0;
        cleanup = () => {
          if (!incoming.complete) req.destroy();
        };
      } else {
        const outgoing = this.session(url).request(
          { ":method": "POST", ":path": path, ...headers },
          { endStream: false },
        );
        // Detach cancellation as soon as both halves finish. Resetting a completed
        // stream can make a peer close the entire multiplexed connection.
        const cancelStream = () => {
          upload.abort();
          if (
            !outgoing.closed &&
            !(outgoing.readableEnded && outgoing.writableEnded)
          )
            outgoing.close(h2.constants.NGHTTP2_CANCEL);
        };
        signal.addEventListener("abort", cancelStream, { once: true });
        cleanup = () => {
          signal.removeEventListener("abort", cancelStream);
          cancelStream();
        };
        outgoing.on("error", () => {});
        outgoing.on("trailers", (h) => {
          trailers = h;
        });
        // A remote CANCEL can close the stream without emitting an error.
        const received = new Promise<Headers>((resolve, reject) => {
          const closed = () =>
            reject(
              new RpcError(
                Status.UNAVAILABLE,
                "Stream closed before response headers",
              ),
            );
          outgoing.once("close", closed);
          outgoing.once("error", reject);
          outgoing.once("response", (headers) => {
            outgoing.off("close", closed);
            outgoing.off("error", reject);
            resolve(headers);
          });
        });
        if (grpc) {
          void send(outgoing, call, upload.signal).catch((cause) => {
            if (!upload.signal.aborted) {
              sendError = cause;
              outgoing.destroy(
                cause instanceof Error
                  ? cause
                  : new Error("Request stream failed"),
              );
            }
          });
        } else outgoing.end(payload);
        stream = outgoing;
        response = await interruptible(received, signal);
        status = Number(response[":status"]);
      }
      notify(options.onHeaders, response);
      if (!grpc) {
        const data = await readBody(
          stream,
          header(response, "content-encoding") ?? "identity",
          limit,
          Status.DATA_LOSS,
          signal,
        );
        notify(options.onTrailers, response, "trailer-");
        if (status !== 200) throw httpError(status, data);
        if (mediaType(response) !== type)
          throw new RpcError(
            Status.DATA_LOSS,
            "Unexpected response content type",
          );
        yield decode(method.output, data, Status.DATA_LOSS);
        return;
      }
      if (status !== 200)
        throw new RpcError(fromHttp(status), "HTTP " + status);
      const trailersOnly = header(response, "grpc-status") !== undefined;
      if (
        mediaType(response) !== type &&
        !(
          (trailersOnly || method.output.format === "proto") &&
          mediaType(response) === "application/grpc"
        )
      )
        throw new RpcError(Status.DATA_LOSS, "Unexpected gRPC content type");
      if (trailersOnly) {
        notify(options.onTrailers, response);
        checkStatus(response);
        return;
      }
      let count = 0;
      let value: unknown;
      for await (const bytes of frames(
        stream,
        header(response, "grpc-encoding") ?? "identity",
        limit,
        Status.DATA_LOSS,
        signal,
      )) {
        count++;
        if (!manyOutputs(method) && count > 1)
          throw new RpcError(Status.DATA_LOSS, "Multiple unary responses");
        value = decode(method.output, bytes, Status.DATA_LOSS);
        if (manyOutputs(method)) yield value;
      }
      notify(options.onTrailers, trailers);
      checkStatus(trailers);
      if (!manyOutputs(method)) {
        if (!count)
          throw new RpcError(Status.DATA_LOSS, "Missing unary response");
        yield value;
      }
    } catch (error) {
      signal.throwIfAborted();
      if (sendError instanceof RpcError) throw sendError;
      if (sendError !== undefined && manyInputs(method))
        throw new RpcError(Status.INTERNAL, "Request stream failed", {
          cause: sendError,
        });
      if (error instanceof RpcError) throw error;
      throw new RpcError(Status.UNAVAILABLE, "Transport failure", {
        cause: error,
      });
    } finally {
      upload.abort();
      cleanup();
    }
  }
}
