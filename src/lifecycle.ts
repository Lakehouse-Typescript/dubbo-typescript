import { RpcError, Status } from "./contract.js";
import type { Writable } from "node:stream";

export function positive(value: number, name: string) {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647)
    throw new RangeError("Expected " + name + " between 1 and 2147483647");
  return value;
}
export function cancelled() {
  return new RpcError(Status.CANCELLED, "Call cancelled");
}
export function expired() {
  return new RpcError(Status.DEADLINE_EXCEEDED, "Deadline exceeded");
}

export class Lifetime {
  private readonly controller = new AbortController();
  readonly signal: AbortSignal = this.controller.signal;
  readonly deadline: number;
  private readonly timer: NodeJS.Timeout;
  private readonly cancel = () => this.abort(cancelled());
  constructor(
    timeoutMs: number,
    private readonly parent?: AbortSignal,
  ) {
    this.deadline = Date.now() + positive(timeoutMs, "timeoutMs");
    this.timer = setTimeout(() => this.abort(expired()), timeoutMs);
    if (parent?.aborted) this.cancel();
    else parent?.addEventListener("abort", this.cancel, { once: true });
  }
  remaining() {
    this.signal.throwIfAborted();
    const ms = this.deadline - Date.now();
    if (ms <= 0) throw expired();
    return ms;
  }
  abort(error: RpcError) {
    this.controller.abort(error);
  }
  dispose() {
    clearTimeout(this.timer);
    this.parent?.removeEventListener("abort", this.cancel);
  }
}

// Release the abort listener after each operation, even on long-lived streams.
export function interruptible<T>(
  work: PromiseLike<T> | T,
  signal: AbortSignal,
): Promise<T> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    Promise.resolve(work).then(
      (value) => {
        signal.removeEventListener("abort", abort);
        resolve(value);
      },
      (err) => {
        signal.removeEventListener("abort", abort);
        reject(err);
      },
    );
  });
}
export async function* iterate<T>(
  values: AsyncIterable<T>,
  signal: AbortSignal,
) {
  const it = values[Symbol.asyncIterator]();
  let finished = false;
  try {
    while (true) {
      signal.throwIfAborted();
      const item = await interruptible(it.next(), signal);
      if (item.done) {
        finished = true;
        return;
      }
      yield item.value;
    }
  } finally {
    if (!finished && it.return)
      void Promise.resolve(it.return()).catch(() => {});
  }
}
export async function one<T>(
  source: AsyncIterable<T>,
  code: Status,
): Promise<T> {
  let found = false;
  let result!: T;
  for await (const value of source) {
    if (found) throw new RpcError(code, "Expected a single message");
    result = value;
    found = true;
  }
  if (!found) throw new RpcError(code, "Missing message");
  return result;
}
export function write(
  stream: Writable,
  chunk: Uint8Array,
  signal: AbortSignal,
) {
  return interruptible(
    new Promise<void>((resolve, reject) => {
      stream.write(chunk, (error) => (error ? reject(error) : resolve()));
    }),
    signal,
  );
}
