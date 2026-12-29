import { RpcError, Status, type Invocation, type Routing } from "./contract.js";
import { routeHeaders } from "./metadata.js";

export interface Endpoint {
  url: string;
  weight?: number;
  tags?: Readonly<Record<string, string>>;
}
export type Address = string | Endpoint;
export type Discovery = (
  invocation: Invocation,
  signal: AbortSignal,
) => readonly Address[] | Promise<readonly Address[]>;
export type Target = Address | readonly Address[] | Discovery;
export type LoadBalance = "roundRobin" | "random" | "leastActive";
export function normalize(
  address: Address,
): Required<Pick<Endpoint, "url" | "weight">> & Endpoint {
  const entry = typeof address === "string" ? { url: address } : address;
  const url = new URL(entry.url.replace(/^tri:\/\//i, "http://"));
  if (
    !["http:", "https:"].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.pathname !== "/" ||
    url.search ||
    url.hash
  )
    throw new TypeError("Expected an HTTP or HTTPS origin");
  const weight = entry.weight ?? 1;
  if (!Number.isSafeInteger(weight) || weight < 0 || weight > 1000000)
    throw new RangeError("Expected a weight from 0 to 1000000");
  return { ...entry, url: url.origin, weight };
}
function key(service: string, route: Routing) {
  return JSON.stringify([service, route.group, route.version]);
}

/** A registration owns just its own lease, including during rolling replacements. */
export class MemoryRegistry {
  private readonly services = new Map<string, Map<string, Endpoint>>();
  register(service: string, address: Address, route: Routing = {}): () => void {
    routeHeaders(route);
    const endpoint = normalize(address);
    const id = key(service, route);
    const entries = this.services.get(id) ?? new Map<string, Endpoint>();
    entries.set(endpoint.url, endpoint);
    this.services.set(id, entries);
    return () => {
      if (entries.get(endpoint.url) !== endpoint) return;
      entries.delete(endpoint.url);
      if (entries.size === 0) this.services.delete(id);
    };
  }
  readonly resolve: Discovery = (invocation) =>
    Array.from(
      this.services.get(key(invocation.service, invocation))?.values() ?? [],
      (e) => ({ ...e }),
    );
}

export class Balancer {
  private readonly active = new Map<string, number>();
  private readonly scores = new Map<string, Map<string, number>>();
  choose(
    call: Invocation,
    addresses: readonly Address[],
    tried: Set<string>,
    strategy: LoadBalance,
  ) {
    const all = new Map(addresses.map(normalize).map((e) => [e.url, e]));
    let pool = Array.from(all.values()).filter((e) => e.weight > 0);
    if (!pool.length)
      throw new RpcError(
        Status.UNAVAILABLE,
        "No available provider for " + call.service,
      );
    const fresh = pool.filter((e) => !tried.has(e.url));
    if (fresh.length) pool = fresh;
    else tried.clear();
    if (strategy === "leastActive") {
      const least = Math.min(...pool.map((e) => this.active.get(e.url) ?? 0));
      pool = pool.filter((e) => (this.active.get(e.url) ?? 0) === least);
    }
    const total = pool.reduce((n, e) => n + e.weight, 0);
    let selected = pool[0]!;
    if (strategy === "random") {
      let ticket = Math.random() * total;
      for (const e of pool) {
        ticket -= e.weight;
        if (ticket < 0) {
          selected = e;
          break;
        }
      }
    } else {
      const id = key(call.service, call);
      const scores = this.scores.get(id) ?? new Map<string, number>();
      this.scores.set(id, scores);
      for (const url of scores.keys())
        if (!all.get(url)?.weight) scores.delete(url);
      let best = -Infinity;
      for (const e of pool) {
        const score = (scores.get(e.url) ?? 0) + e.weight;
        scores.set(e.url, score);
        if (score > best) {
          best = score;
          selected = e;
        }
      }
      scores.set(selected.url, best - total);
    }
    const url = selected.url;
    this.active.set(url, (this.active.get(url) ?? 0) + 1);
    tried.add(url);
    return {
      url,
      release: () => {
        const count = this.active.get(url)! - 1;
        if (count) this.active.set(url, count);
        else this.active.delete(url);
      },
    };
  }
}
