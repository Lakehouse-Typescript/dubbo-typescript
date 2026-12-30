import test from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import {
  createClient,
  createServer,
  defineService,
  json,
  unary,
  bidi,
  serverStream,
  clientStream,
  RpcError,
  Status,
  MemoryRegistry,
  getBinaryMetadata,
  setBinaryMetadata,
} from "dubbo-typescript";

const j = json();
const service = defineService("test.Messages", {
  echo: unary(j, j, { name: "Echo", idempotent: true }),
  write: unary(j, j),
  each: serverStream(j, j),
  sum: clientStream(j, j),
  chat: bidi(j, j),
});
const defaults = {
  echo: (value) => value,
  write: (value) => value,
  async *each(n) {
    for (let i = 0; i < n; i++) yield i;
  },
  async sum(values) {
    let total = 0;
    for await (const n of values) total += n;
    return total;
  },
  async *chat(values) {
    for await (const value of values) yield value;
  },
};
const route = { group: "blue", version: "1.2" };
async function* emit(...items) {
  yield* items;
}
async function setup(
  t,
  {
    handlers = {},
    transport = "grpc",
    clientOptions = {},
    serverOptions = {},
    routing = {},
  } = {},
) {
  const server = createServer(serverOptions).provide(
    service,
    { ...defaults, ...handlers },
    routing,
  );
  const target = await server.listen({
    protocol: transport === "http" ? "http" : "http2",
  });
  const client = createClient({ target, transport, ...clientOptions });
  t.after(async () => {
    client.close();
    await server.close(100);
  });
  return { server, client, target, api: client.bind(service, routing) };
}
const code = (code) => ({ name: "RpcError", code });

for (const transport of ["http", "http2", "grpc"]) {
  test(
    transport +
      " keeps repeated binary request, response and trailer values separate",
    async (t) => {
      const values = [
        Buffer.of(1),
        Buffer.of(2, 255),
        Buffer.alloc(0),
        Buffer.of(3, 4, 5),
      ];
      const metadata = {};
      setBinaryMetadata(metadata, "trace-bin", values);
      const { api } = await setup(t, {
        transport,
        clientOptions: { metadata },
        handlers: {
          echo(v, ctx) {
            const received = getBinaryMetadata(ctx.metadata, "trace-bin");
            assert.deepEqual(ctx.metadata["trace-bin"], received[0]);
            setBinaryMetadata(ctx.headers, "trace-bin", received);
            setBinaryMetadata(ctx.trailers, "trace-bin", received.toReversed());
            return v;
          },
        },
      });
      for (const override of [undefined, { "trace-bin": Buffer.of(73) }]) {
        let headers, trailers;
        const expected = override ? [override["trace-bin"]] : values;
        await api.echo(1, {
          metadata: override,
          onHeaders: (h) => (headers = getBinaryMetadata(h, "trace-bin")),
          onTrailers: (h) => (trailers = getBinaryMetadata(h, "trace-bin")),
        });
        assert.deepEqual(headers, expected);
        assert.deepEqual(trailers, expected.toReversed());
      }
      metadata["trace-bin"] = Buffer.of(9);
      assert.deepEqual(getBinaryMetadata(metadata, "trace-bin"), [
        Buffer.of(9),
      ]);
      setBinaryMetadata(metadata, "trace-bin", []);
      assert.deepEqual(getBinaryMetadata(metadata, "trace-bin"), []);
      assert.equal(Object.hasOwn(metadata, "trace-bin"), false);
      assert.throws(
        () => setBinaryMetadata(metadata, "x-bin", ["abc"]),
        TypeError,
      );
      assert.throws(() => setBinaryMetadata(metadata, "x", values), TypeError);
    },
  );
  test(
    transport + " carries group, version, gzip, headers and trailers",
    async (t) => {
      const { api, client } = await setup(t, {
        transport,
        routing: route,
        clientOptions: { gzip: true, metadata: { "x-test": "before" } },
        handlers: {
          echo(v, ctx) {
            assert.equal(ctx.group, "blue");
            assert.equal(ctx.version, "1.2");
            assert.equal(ctx.method, "Echo");
            assert.equal(ctx.metadata["x-test"], "after");
            assert.deepEqual([...ctx.metadata["blob-bin"]], [0, 255]);
            ctx.headers["x-server"] = "ok";
            ctx.trailers["result-bin"] = Buffer.of(2, 3);
            return v;
          },
        },
      });
      let headers, trailers;
      const input = { text: "⭐".repeat(2000) };
      assert.deepEqual(
        await api.echo(input, {
          metadata: { "x-test": "after", "blob-bin": Buffer.of(0, 255) },
          onHeaders: (h) => (headers = h),
          onTrailers: (h) => (trailers = h),
        }),
        input,
      );
      assert.equal(headers["x-server"], "ok");
      assert.deepEqual([...trailers["result-bin"]], [2, 3]);
      await assert.rejects(
        client.bind(service).echo(12),
        code(Status.UNIMPLEMENTED),
      );
    },
  );
  test(
    transport + " preserves explicit errors and hides unexpected details",
    async (t) => {
      const { api } = await setup(t, {
        transport,
        handlers: {
          echo() {
            throw new RpcError(Status.PERMISSION_DENIED, "denied 50% 東京");
          },
          write() {
            throw new Error("private");
          },
        },
      });
      await assert.rejects(api.echo(null), {
        code: 7,
        message: "denied 50% 東京",
      });
      await assert.rejects(api.write(null), {
        code: 13,
        message: "Internal server error",
      });
    },
  );
  test(transport + " enforces request and response size limits", async (t) => {
    const { api } = await setup(t, {
      transport,
      serverOptions: { maxMessageBytes: 100 },
      clientOptions: { gzip: true },
      handlers: { write: () => "x".repeat(200) },
    });
    await assert.rejects(api.echo("x".repeat(400)), code(8));
    await assert.rejects(api.write("ok"), code(8));
    assert.equal(await api.echo(1), 1);
  });
}
test("all streaming shapes, empty sequences, ordered concurrent calls and partial errors", async (t) => {
  const { api } = await setup(t, {
    clientOptions: { gzip: true },
    handlers: {
      async *each(n) {
        yield* defaults.each(n);
        if (n === 2) throw new RpcError(10, "over");
      },
    },
  });
  assert.deepEqual(await Array.fromAsync(api.each(3)), [0, 1, 2]);
  assert.deepEqual(await Array.fromAsync(api.each(0)), []);
  assert.equal(await api.sum(emit(1, 2, 3)), 6);
  assert.equal(await api.sum(emit()), 0);
  const many = Array.from({ length: 64 }, (_, i) => i);
  assert.deepEqual(await Promise.all(many.map((i) => api.echo(i))), many);
  assert.deepEqual(await Array.fromAsync(api.chat(emit(...many))), many);
  const seen = [];
  await assert.rejects(async () => {
    for await (const item of api.each(2)) seen.push(item);
  }, code(10));
  assert.deepEqual(seen, [0, 1]);
});
test("duplex replies before the next input is produced", async (t) => {
  const { api } = await setup(t);
  const gate = Promise.withResolvers();
  async function* source() {
    yield 41;
    await gate.promise;
    yield 42;
  }
  const it = api.chat(source())[Symbol.asyncIterator]();
  assert.equal((await it.next()).value, 41);
  gate.resolve();
  assert.equal((await it.next()).value, 42);
  assert.equal((await it.next()).done, true);
});
test("breaking a stream cancels the provider", async (t) => {
  const stopped = Promise.withResolvers();
  const { api } = await setup(t, {
    handlers: {
      async *each(_, ctx) {
        try {
          yield "start";
          await once(ctx.signal, "abort");
        } finally {
          stopped.resolve();
        }
      },
    },
  });
  for await (const value of api.each(1)) {
    assert.equal(value, "start");
    break;
  }
  await stopped.promise;
  assert.equal(await api.echo(1), 1);
});
test("server enforces its deadline while a handler is blocked", async (t) => {
  const { api } = await setup(t, {
    serverOptions: { maxTimeoutMs: 50 },
    handlers: { echo: () => new Promise(() => {}) },
  });
  await assert.rejects(api.echo(null), code(4));
});
test("abort, deadline, shutdown and pre-aborted discovery", async (t) => {
  let started = Promise.withResolvers();
  const { api, client } = await setup(t, {
    handlers: {
      echo: () => {
        started.resolve();
        return new Promise(() => {});
      },
    },
  });
  await assert.rejects(api.echo(0, { signal: AbortSignal.abort() }), code(1));
  await assert.rejects(api.echo(1, { timeoutMs: 50 }), code(4));
  const controller = new AbortController();
  started = Promise.withResolvers();
  const pending = api.echo(2, { signal: controller.signal });
  await started.promise;
  controller.abort();
  await assert.rejects(pending, code(1));
  started = Promise.withResolvers();
  const closing = api.echo(3);
  await started.promise;
  client.close();
  await assert.rejects(closing, code(1));
  await assert.rejects(api.echo(4), code(9));
});
test("registry replacement, filtering, weighted balance and withdrawal", async (t) => {
  const registry = new MemoryRegistry();
  const { api, target } = await setup(t, {
    handlers: { echo: () => 1 },
    routing: route,
    clientOptions: {
      target: registry.resolve,
      filter: (e) => e.tags.zone === "active",
    },
  });
  const other = await setup(t, { handlers: { echo: () => 2 }, routing: route });
  await assert.rejects(api.echo(0), code(14));
  const stale = registry.register(
    service.name,
    { url: target, tags: { zone: "old" } },
    route,
  );
  const release = registry.register(
    service.name,
    { url: target, weight: 2, tags: { zone: "active" } },
    route,
  );
  stale();
  const remove = registry.register(
    service.name,
    { url: other.target, tags: { zone: "active" } },
    route,
  );
  assert.deepEqual(
    await Promise.all([1, 2, 3].map((n) => api.echo(n))),
    [1, 2, 1],
  );
  release();
  assert.equal(await api.echo(null), 2);
  remove();
  await assert.rejects(api.echo(null), code(14));
});
test("only idempotent unary calls fail over, sharing one deadline", async (t) => {
  let calls = 0;
  const fail = () => {
    calls++;
    throw new RpcError(14, "try later");
  };
  const first = await setup(t, { handlers: { echo: fail, write: fail } });
  const second = await setup(t);
  for (const name of ["echo", "write"]) {
    const client = createClient({
      target: [first.target, second.target],
      retries: 1,
      retryDelayMs: 0,
    });
    t.after(() => client.close());
    const result = client.bind(service)[name](123);
    if (name === "echo") assert.equal(await result, 123);
    else await assert.rejects(result, code(14));
  }
  assert.equal(calls, 2);
  const c = createClient({
    target: first.target,
    retries: 2,
    retryDelayMs: 1000,
    timeoutMs: 100,
  });
  t.after(() => c.close());
  await assert.rejects(c.bind(service).echo(null), code(4));
});
test("server drains a call already in progress", async (t) => {
  const started = Promise.withResolvers();
  const { api, server } = await setup(t, {
    handlers: {
      async echo(n) {
        started.resolve();
        await delay(30);
        return n;
      },
    },
  });
  const pending = api.echo(42);
  await started.promise;
  const draining = server.close();
  assert.equal(await pending, 42);
  await draining;
  await assert.rejects(server.listen(), /closed/);
});
test("application callbacks and input failures do not trigger retries", async (t) => {
  let calls = 0;
  const { api } = await setup(t, {
    handlers: {
      echo() {
        calls++;
        return "ok";
      },
    },
    clientOptions: { retries: 2 },
  });
  await assert.rejects(
    api.echo(null, {
      onHeaders() {
        throw new Error("hook");
      },
    }),
    code(13),
  );
  assert.equal(calls, 1);
  async function* broken() {
    yield 1;
    throw new Error("source failed");
  }
  await assert.rejects(api.sum(broken()), {
    message: "Request stream failed",
    code: 13,
  });
  await assert.rejects(api.echo(1n), code(3));
  assert.equal(await api.echo("ok"), "ok");
});
test("least-active selection bypasses a busy provider and random ignores zero weights", async (t) => {
  const gate = Promise.withResolvers();
  const started = Promise.withResolvers();
  const first = await setup(t, {
    handlers: {
      async echo() {
        started.resolve();
        await gate.promise;
        return 1;
      },
    },
  });
  const second = await setup(t, { handlers: { echo: () => 2 } });
  const client = createClient({
    target: [first.target, second.target],
    balance: "leastActive",
  });
  t.after(() => client.close());
  const api = client.bind(service);
  const pending = api.echo(1);
  await started.promise;
  assert.equal(await api.echo(2), 2);
  gate.resolve();
  assert.equal(await pending, 1);
  const weighted = createClient({
    target: [{ url: first.target, weight: 0 }, second.target],
    balance: "random",
  });
  t.after(() => weighted.close());
  assert.equal(await weighted.bind(service).echo(2), 2);
});
test("provider rejects unauthorized calls and limits concurrency", async (t) => {
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers();
  const { api } = await setup(t, {
    serverOptions: {
      maxConcurrentCalls: 1,
      authorize(ctx) {
        if (ctx.metadata.tenant !== "a") throw new RpcError(16, "unauthorized");
      },
    },
    handlers: {
      async echo() {
        started.resolve();
        await gate.promise;
        return 1;
      },
    },
  });
  await assert.rejects(api.echo(0), code(16));
  const pending = api.echo(1, { metadata: { tenant: "a" } });
  await started.promise;
  await assert.rejects(api.echo(2, { metadata: { tenant: "a" } }), code(8));
  gate.resolve();
  assert.equal(await pending, 1);
});
test("discovery is cancellable and part of the deadline", async (t) => {
  const { api } = await setup(t, {
    clientOptions: { target: () => new Promise(() => {}) },
  });
  await assert.rejects(api.echo(1, { timeoutMs: 20 }), code(4));
});
test("closing a listener during startup settles both promises", async () => {
  const server = createServer();
  const starting = server.listen();
  const closing = server.close(0);
  await Promise.all([assert.rejects(starting, /closed|address/i), closing]);
});
test("a port conflict leaves other listeners usable", async (t) => {
  const { api, target, server } = await setup(t);
  await assert.rejects(server.listen({ port: Number(new URL(target).port) }), {
    code: "EADDRINUSE",
  });
  assert.equal(await api.echo(7), 7);
});
test("small message limits admit tiny messages when gzip would expand them", async (t) => {
  for (const transport of ["http", "http2", "grpc"]) {
    const { api } = await setup(t, {
      transport,
      serverOptions: { maxMessageBytes: 8 },
      clientOptions: { maxMessageBytes: 8, gzip: true },
    });
    assert.equal(await api.echo(2), 2);
  }
});
test("tri scheme resolves a direct Triple endpoint", async (t) => {
  const { target } = await setup(t);
  const client = createClient({ target: target.replace("http:", "tri:") });
  t.after(() => client.close());
  assert.equal(await client.bind(service).echo("ready"), "ready");
});
test("completion leaves the handler signal clear and cancellation reaches a paused stream", async (t) => {
  let completedSignal;
  const stopped = Promise.withResolvers();
  const { api } = await setup(t, {
    handlers: {
      echo(n, ctx) {
        completedSignal = ctx.signal;
        return n;
      },
      async *each(_, ctx) {
        ctx.signal.addEventListener("abort", () => stopped.resolve(), {
          once: true,
        });
        yield 1;
        await stopped.promise;
      },
    },
  });
  assert.equal(await api.echo(1), 1);
  assert.equal(completedSignal.aborted, false);
  const controller = new AbortController();
  const it = api.each(1, { signal: controller.signal })[Symbol.asyncIterator]();
  assert.equal((await it.next()).value, 1);
  controller.abort();
  await stopped.promise;
  await assert.rejects(it.next(), code(1));
});
test("a single recovering provider can serve the next idempotent attempt", async (t) => {
  let attempts = 0;
  const { api } = await setup(t, {
    clientOptions: { retries: 1, retryDelayMs: 0 },
    handlers: {
      echo(x) {
        if (++attempts === 1) throw new RpcError(14, "busy");
        return x;
      },
    },
  });
  assert.equal(await api.echo("recovered"), "recovered");
  assert.equal(attempts, 2);
});
test("HTTP cancellation during a pending request releases the provider", async (t) => {
  const entered = Promise.withResolvers(),
    stopped = Promise.withResolvers();
  const { api } = await setup(t, {
    transport: "http",
    handlers: {
      async echo(n, ctx) {
        entered.resolve();
        await once(ctx.signal, "abort");
        stopped.resolve();
        return n;
      },
    },
  });
  const control = new AbortController();
  const result = api.echo(1, { signal: control.signal });
  await entered.promise;
  control.abort();
  await assert.rejects(result, code(1));
  await stopped.promise;
});
test("bare requests to streaming methods preserve the HTTP error when logging fails", async (t) => {
  const { target } = await setup(t, {
    transport: "http",
    serverOptions: {
      onError() {
        throw new Error("logger busy");
      },
    },
  });
  const res = await fetch(target + "/test.Messages/each", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: "[3]",
  });
  assert.equal(res.status, 415);
  assert.equal((await res.json()).code, 12);
});
test("positional JSON validates arguments at each boundary", async (t) => {
  const pair = json((value) => {
    if (!Array.isArray(value) || value.length !== 2)
      throw new Error("expected two");
    return value;
  });
  const adder = defineService("demo.Adder", {
    add: unary(pair, j, { positional: true }),
  });
  const server = createServer().provide(adder, { add: ([a, b]) => a + b });
  const client = createClient({
    target: await server.listen({ protocol: "http" }),
    transport: "http",
  });
  t.after(async () => {
    client.close();
    await server.close();
  });
  const api = client.bind(adder);
  assert.equal(await api.add([10, 20]), 30);
  await assert.rejects(api.add({}), code(3));
  await assert.rejects(api.add([1]), code(3));
});
