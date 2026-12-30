import {
  RpcError,
  Status,
  manyOutputs,
  selectFormat,
  type MessageFormat,
  type Service,
  type Method,
  type Routing,
  type Invocation,
  type Client,
  type CallOptions,
} from "./contract.js";
import { type Metadata, encodeMetadata, routeHeaders } from "./metadata.js";
import {
  Lifetime,
  positive,
  one,
  interruptible,
  cancelled,
} from "./lifecycle.js";
import {
  Balancer,
  type Target,
  type LoadBalance,
  type Endpoint,
  type Address,
} from "./discovery.js";
import { Connections, type Transport, type ClientTLS } from "./transport.js";
import { defaultLimit } from "./wire.js";
import { setTimeout as sleep } from "node:timers/promises";

export interface ClientOptions {
  target: Target;
  transport?: Transport;
  format?: MessageFormat;
  tls?: ClientTLS;
  metadata?: Metadata;
  timeoutMs?: number;
  maxMessageBytes?: number;
  gzip?: boolean;
  balance?: LoadBalance;
  retries?: number;
  retryDelayMs?: number;
  filter?: (endpoint: Endpoint, call: Invocation) => boolean;
}
export class TripleClient {
  private readonly pool: Connections;
  private readonly balance = new Balancer();
  private readonly limit: number;
  private readonly timeout: number;
  private readonly retries: number;
  private readonly delay: number;
  private readonly calls = new Set<Lifetime>();
  private closed = false;
  constructor(private readonly options: ClientOptions) {
    this.pool = new Connections(options.tls ?? {});
    this.limit = positive(
      options.maxMessageBytes ?? defaultLimit,
      "maxMessageBytes",
    );
    this.timeout = positive(options.timeoutMs ?? 30000, "timeoutMs");
    this.retries = options.retries ?? 0;
    if (
      !Number.isSafeInteger(this.retries) ||
      this.retries < 0 ||
      this.retries > 100
    )
      throw new RangeError("Expected retries from 0 to 100");
    this.delay = options.retryDelayMs ?? 25;
    if (this.delay !== 0) positive(this.delay, "retryDelayMs");
  }
  bind<S extends Service>(service: S, routing: Routing = {}): Client<S> {
    routeHeaders(routing);
    const methods: Record<string, unknown> = Object.create(null);
    for (const [name, method] of Object.entries(service.methods)) {
      const call = {
        ...routing,
        service: service.name,
        method: method.name ?? name,
      };
      methods[name] = (input: unknown, options: CallOptions = {}) => {
        const results = this.invoke(call, method, input, options);
        return manyOutputs(method) ? results : one(results, Status.DATA_LOSS);
      };
    }
    return Object.freeze(methods) as Client<S>;
  }
  close() {
    this.closed = true;
    for (const call of this.calls) call.abort(cancelled());
    this.pool.close();
  }
  private async *invoke(
    call: Invocation,
    descriptor: Method,
    input: unknown,
    options: CallOptions,
  ) {
    if (this.closed)
      throw new RpcError(Status.FAILED_PRECONDITION, "Client closed");
    const method = selectFormat(
      descriptor,
      options.format ?? this.options.format,
    );
    if (!method)
      throw new RpcError(
        Status.INVALID_ARGUMENT,
        "Unsupported message format for " + call.method,
      );
    const life = new Lifetime(
      options.timeoutMs ?? this.timeout,
      options.signal,
    );
    this.calls.add(life);
    try {
      const {
        target,
        transport = "grpc",
        gzip = false,
        balance = "roundRobin",
        filter,
      } = this.options;
      const headers = {
        ...encodeMetadata(this.options.metadata ?? {}),
        ...encodeMetadata(options.metadata ?? {}),
        ...routeHeaders(call),
      };
      const path = "/" + call.service + "/" + call.method;
      const retries =
        method.kind === "unary" && method.idempotent ? this.retries : 0;
      const tried = new Set<string>();
      for (let attempt = 0; ; attempt++) {
        life.remaining();
        const entries: readonly Address[] =
          typeof target === "function"
            ? await interruptible(target(call, life.signal), life.signal)
            : Array.isArray(target)
              ? target
              : [target as Address];
        const available = filter
          ? entries.filter((e) =>
              filter(typeof e === "string" ? { url: e } : e, call),
            )
          : entries;
        const provider = this.balance.choose(call, available, tried, balance);
        try {
          yield* this.pool.request({
            url: provider.url,
            headers: { ...headers },
            method,
            path,
            input,
            options,
            life,
            limit: this.limit,
            transport,
            gzip,
          });
          return;
        } catch (error) {
          if (
            attempt >= retries ||
            !(error instanceof RpcError) ||
            error.code !== Status.UNAVAILABLE
          )
            throw error;
        } finally {
          provider.release();
        }
        if (this.delay)
          await sleep(
            Math.min(this.delay * 2 ** attempt, life.remaining()),
            undefined,
            { signal: life.signal },
          );
      }
    } catch (error) {
      life.signal.throwIfAborted();
      throw error;
    } finally {
      this.calls.delete(life);
      life.dispose();
    }
  }
}
export function createClient(options: ClientOptions) {
  return new TripleClient(options);
}
