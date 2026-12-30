import test from "node:test";
import assert from "node:assert/strict";
import * as h2 from "node:http2";
import { Readable } from "node:stream";
import { once } from "node:events";
import { gzipSync } from "node:zlib";
import {
  createServer,
  createClient,
  unary,
  json,
  defineService,
  Status,
  RpcError,
  protobuf,
  bidi,
  getBinaryMetadata,
} from "dubbo-typescript";
import {
  frames,
  frame,
  timeout,
  grpcTimeout,
  httpError,
} from "../dist/wire.js";
import { metadata } from "../dist/metadata.js";

test("coalesced binary fields accept padded and unpadded values independently", () => {
  const headers = metadata({ "trace-bin": ["AQ, Ag==", "A/8=, BA"] });
  assert.deepEqual(getBinaryMetadata(headers, "trace-bin"), [
    Buffer.of(1),
    Buffer.of(2),
    Buffer.of(3, 255),
    Buffer.of(4),
  ]);
  for (const value of ["A", "AA=", "AA==, !", "AQ,AQ==AQ"]) {
    assert.throws(() => metadata({ "trace-bin": value }), {
      code: Status.INVALID_ARGUMENT,
    });
  }
});

const j = json();
const svc = defineService("demo.Service", {
  call: unary(j, j, { name: "Call", idempotent: true }),
});
const seq = (chunks) =>
  Array.fromAsync(
    frames(
      Readable.from(chunks),
      "gzip",
      1024,
      3,
      new AbortController().signal,
    ),
  );
test("every split of empty, compressed and adjacent frames", async () => {
  const values = [
    Buffer.alloc(0),
    Buffer.from("message"),
    Buffer.from("gamma".repeat(40)),
  ];
  const data = Buffer.concat(
    await Promise.all(values.map((v, i) => frame(v, i === 2, 1024))),
  );
  for (let i = 1; i < data.length; i++)
    assert.deepEqual(
      await seq([data.subarray(0, i), data.subarray(i)]),
      values,
    );
  assert.deepEqual(await seq([...data].map((n) => Buffer.of(n))), values);
});
test("short frames, invalid gzip, invalid flags and oversized lengths are rejected", async () => {
  for (const input of [
    [0],
    [0, 0, 0, 0, 1],
    [2, 0, 0, 0, 0],
    [1, 0, 0, 0, 1, 42],
  ]) {
    await assert.rejects(seq([Buffer.from(input)]), { code: 3 });
  }
  await assert.rejects(seq([Buffer.of(0, 255, 255, 255, 255)]), { code: 8 });
  const payload = gzipSync(Buffer.alloc(1500));
  await assert.rejects(
    seq([Buffer.concat([Buffer.of(1, 0, 0, 0, payload.length), payload])]),
    { code: 8 },
  );
});
test("all deadline units, local caps and inferred HTTP error codes", () => {
  for (const [s, n] of Object.entries({
    "1H": 3600000,
    "2M": 120000,
    "5S": 5000,
    "1m": 1,
    "12u": 1,
    "1000001n": 2,
  }))
    assert.equal(timeout(s, true, 4000000), n);
  assert.equal(timeout(undefined, true, 22), 22);
  assert.equal(timeout("100", false, 22), 22);
  assert.equal(grpcTimeout(100000001), "100001S");
  for (const s of ["-1S", "1.5m", "123456789n", "3d"])
    assert.throws(() => timeout(s, true, 1000), { code: 3 });
  assert.throws(() => timeout("0m", true, 1000), { code: 4 });
  assert.equal(httpError(502, Buffer.from("gateway")).code, 14);
  assert.equal(httpError(500, Buffer.from('{"status":30}')).code, 4);
});
test("bare request matches the Java argument array and rejects invalid calls", async (t) => {
  const server = createServer().provide(svc, { call: (value) => value });
  const target = await server.listen({ protocol: "http" });
  t.after(() => server.close());
  const url = target + "/demo.Service/Call";
  const send = (body, headers = {}) =>
    fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body,
    });
  assert.equal((await fetch(url)).status, 405);
  assert.equal((await send("{}")).status, 400);
  assert.equal((await send("[")).status, 400);
  assert.equal((await send('["a",1]')).status, 400);
  assert.equal(
    (await send("[]", { "content-type": "application/xml" })).status,
    415,
  );
  assert.equal(
    (await send("[2]", { "content-encoding": "weird" })).status,
    415,
  );
  assert.equal(
    (await send("[2]", { "tri-service-timeout": "-1" })).status,
    400,
  );
  assert.equal((await send("[2]", { "tri-service-group": "red" })).status, 404);
  assert.deepEqual(await (await send('[{"a":1}]')).json(), { a: 1 });
});
test("reject invalid routing, codec combinations and metadata before sending", async (t) => {
  assert.throws(() => defineService("a/b", { a: unary(j, j) }));
  assert.throws(() =>
    defineService("a", { x: unary(j, j, { name: "same" }), same: unary(j, j) }),
  );
  assert.throws(() => defineService("a", {}));
  assert.throws(() => unary(protobuf({}), j));
  assert.throws(() => bidi(j, j, { positional: true }));
  assert.throws(() => new RpcError(Status.OK, ""));
  assert.throws(() => createClient({ target: [], retries: -1 }));
  assert.throws(() => createServer({ maxTimeoutMs: 0 }));
  const server = createServer().provide(svc, { call: (x) => x });
  assert.throws(() => server.provide(svc, { call: (x) => x }));
  assert.throws(() => server.provide(svc, {}, { group: "b" }));
  const client = createClient({ target: [] });
  t.after(() => client.close());
  assert.throws(() => client.bind(svc, { version: "\n" }));
  for (const metadata of [
    { "x-test": "\n" },
    { "grpc-timeout": "111" },
    { "a-bin": "x" },
    { host: "x" },
    { "content-type": "a" },
    { "tri-service-group": "x" },
  ]) {
    await assert.rejects(client.bind(svc).call(1, { metadata }), TypeError);
  }
  for (const target of [
    "file:///tmp",
    "http://example.com/path",
    { url: "http://example.com", weight: -1 },
  ]) {
    const c = createClient({ target });
    await assert.rejects(c.bind(svc).call(1));
    c.close();
  }
});

async function raw(t, handle, options = {}) {
  const server = h2.createServer();
  server.on("stream", (stream, headers) => {
    stream.on("error", () => {});
    stream.resume();
    handle(stream, headers);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const client = createClient({
    target: "http://127.0.0.1:" + server.address().port,
    timeoutMs: 1500,
    ...options,
  });
  t.after(() => {
    client.close();
    server.close();
  });
  return client.bind(svc);
}
test("trailers-only errors use the status even with generic gRPC media type", async (t) => {
  const api = await raw(t, (stream) =>
    stream.respond(
      {
        ":status": 200,
        "content-type": "application/grpc",
        "grpc-status": "7",
        "grpc-message": "denied%20here",
      },
      { endStream: true },
    ),
  );
  await assert.rejects(api.call(1), { code: 7, message: "denied here" });
});
test("a peer reset before headers fails promptly", async (t) => {
  const api = await raw(t, (stream) =>
    stream.close(h2.constants.NGHTTP2_CANCEL),
  );
  await assert.rejects(api.call(1), { code: 14 });
});
test("successful status still requires exactly one unary response", async (t) => {
  const api = await raw(t, (stream) =>
    stream.respond(
      {
        ":status": 200,
        "content-type": "application/grpc+json",
        "grpc-status": "0",
      },
      { endStream: true },
    ),
  );
  await assert.rejects(api.call(1), { code: 15 });
});
test("missing status and multiple unary responses fail before returning a value", async (t) => {
  const message = Buffer.of(0, 0, 0, 0, 1, 49);
  for (const count of [1, 2]) {
    const api = await raw(t, (stream) => {
      stream.respond({
        ":status": 200,
        "content-type": "application/grpc+json",
      });
      stream.end(Buffer.concat(Array(count).fill(message)));
    });
    await assert.rejects(api.call(1), { code: count === 1 ? 2 : 15 });
  }
});
test("a network failure advances to the next provider", async (t) => {
  const tmp = h2.createServer().listen(0, "127.0.0.1");
  await once(tmp, "listening");
  const dead = "http://127.0.0.1:" + tmp.address().port;
  tmp.close();
  await once(tmp, "close");
  const server = createServer().provide(svc, { call: (x) => x });
  const target = await server.listen();
  const client = createClient({
    target: [dead, target],
    retries: 1,
    retryDelayMs: 0,
  });
  t.after(async () => {
    client.close();
    await server.close(100);
  });
  assert.equal(await client.bind(svc).call(42), 42);
});
test("cancellation suppresses later frames in the same network chunk", async () => {
  const controller = new AbortController();
  const data = Buffer.of(0, 0, 0, 0, 1, 49, 0, 0, 0, 0, 1, 50);
  const it = frames(
    Readable.from([data]),
    "identity",
    100,
    Status.DATA_LOSS,
    controller.signal,
  );
  assert.equal((await it.next()).value.toString(), "1");
  controller.abort(new RpcError(Status.CANCELLED, "stop"));
  await assert.rejects(it.next(), { code: Status.CANCELLED });
});
test("a malformed percent escape preserves the remote status and original text", async (t) => {
  const api = await raw(t, (stream) =>
    stream.respond(
      {
        ":status": 200,
        "content-type": "application/grpc",
        "grpc-status": "7",
        "grpc-message": "50% failed",
      },
      { endStream: true },
    ),
  );
  await assert.rejects(api.call(1), { code: 7, message: "50% failed" });
});
