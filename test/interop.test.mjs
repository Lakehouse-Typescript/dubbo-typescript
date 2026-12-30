import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import * as grpc from "@grpc/grpc-js";
import {
  compileProtoFiles,
  parseProto,
  encodeMessage,
  decodeMessage,
} from "buffers-protocol";
import {
  createClient,
  createServer,
  defineService,
  protobuf,
  unary,
  serverStream,
  clientStream,
  bidi,
  RpcError,
  Status,
  getBinaryMetadata,
  setBinaryMetadata,
} from "dubbo-typescript";

const schema = compileProtoFiles([
  parseProto('syntax="proto3"; message Number {sint32 n = 1;}', "number.proto"),
]);
const codec = protobuf({
  encode: (n) => encodeMessage(schema, "Number", { n }),
  decode: (bytes) => decodeMessage(schema, "Number", bytes).n,
});
const api = defineService("calc.Calculator", {
  Echo: unary(codec, codec),
  Range: serverStream(codec, codec),
  Sum: clientStream(codec, codec),
  Double: bidi(codec, codec),
});
const impl = {
  Echo(n) {
    if (n < 0) throw new RpcError(Status.INVALID_ARGUMENT, "positive only");
    return n;
  },
  async *Range(n) {
    for (let i = 0; i < n; i++) yield i;
  },
  async Sum(items) {
    let n = 0;
    for await (const i of items) n += i;
    return n;
  },
  async *Double(items) {
    for await (const i of items) yield i * 2;
  },
};
const serialize = (n) => Buffer.from(codec.encode(n));
const definitions = Object.fromEntries(
  ["Echo", "Range", "Sum", "Double"].map((key, index) => [
    key,
    {
      path: "/calc.Calculator/" + key,
      requestStream: index >= 2,
      responseStream: index % 2 === 1,
      requestSerialize: serialize,
      requestDeserialize: codec.decode,
      responseSerialize: serialize,
      responseDeserialize: codec.decode,
    },
  ]),
);
async function* numbers() {
  yield 5;
  yield 6;
  yield 7;
}
const callback = (fn) =>
  new Promise((resolve, reject) =>
    fn((err, value) => (err ? reject(err) : resolve(value))),
  );

test("gRPC-JS consumer calls a Triple provider in all four modes", async (t) => {
  const provider = createServer().provide(api, {
    ...impl,
    Echo(n, context) {
      const values = getBinaryMetadata(context.metadata, "trace-bin");
      setBinaryMetadata(context.headers, "trace-bin", values);
      return impl.Echo(n);
    },
  });
  const origin = await provider.listen();
  const Client = grpc.makeGenericClientConstructor(definitions, "Calculator");
  const client = new Client(
    new URL(origin).host,
    grpc.credentials.createInsecure(),
  );
  t.after(async () => {
    client.close();
    await provider.close(200);
  });
  const trace = new grpc.Metadata();
  trace.add("trace-bin", Buffer.of(1));
  trace.add("trace-bin", Buffer.of(2, 3));
  let observed;
  const reply = await callback((cb) =>
    client.Echo(55, trace, cb).on("metadata", (m) => {
      observed = m.get("trace-bin");
    }),
  );
  assert.equal(reply, 55);
  assert.deepEqual(observed, trace.get("trace-bin"));
  await assert.rejects(
    callback((cb) => client.Echo(-1, cb)),
    { code: 3, details: "positive only" },
  );
  assert.deepEqual(await Array.fromAsync(client.Range(4)), [0, 1, 2, 3]);
  assert.equal(
    await callback((cb) => {
      const stream = client.Sum(cb);
      stream.write(7);
      stream.end(8);
    }),
    15,
  );
  const duplex = client.Double();
  duplex.write(8);
  duplex.end(9);
  assert.deepEqual(await Array.fromAsync(duplex), [16, 18]);
});

test("Triple consumer calls a gRPC-JS provider in all four modes", async (t) => {
  const server = new grpc.Server();
  server.addService(definitions, {
    Echo(call, done) {
      if (call.request < 0)
        return done({
          code: grpc.status.INVALID_ARGUMENT,
          details: "negative",
        });
      done(null, call.request);
    },
    Range(call) {
      for (let i = 0; i < call.request; i++) call.write(i);
      call.end();
    },
    Sum(call, done) {
      let n = 0;
      call.on("data", (i) => (n += i));
      call.on("end", () => done(null, n));
    },
    Double(call) {
      call.on("data", (i) => call.write(2 * i));
      call.on("end", () => call.end());
    },
  });
  const port = await callback((cb) =>
    server.bindAsync(
      "127.0.0.1:0",
      grpc.ServerCredentials.createInsecure(),
      cb,
    ),
  );
  const client = createClient({
    target: "http://127.0.0.1:" + port,
    gzip: true,
  });
  t.after(() => {
    client.close();
    server.forceShutdown();
  });
  const c = client.bind(api);
  assert.equal(await c.Echo(21), 21);
  await assert.rejects(c.Echo(-1), { code: 3, message: "negative" });
  assert.deepEqual(await Array.fromAsync(c.Range(4)), [0, 1, 2, 3]);
  assert.equal(await c.Sum(numbers()), 18);
  assert.deepEqual(await Array.fromAsync(c.Double(numbers())), [10, 12, 14]);
});

for (const transport of ["http", "http2"]) {
  test("bare Protobuf over " + transport, async (t) => {
    const provider = createServer().provide(api, impl);
    const client = createClient({
      target: await provider.listen({ protocol: transport }),
      transport,
    });
    t.after(async () => {
      client.close();
      await provider.close(100);
    });
    const c = client.bind(api);
    assert.equal(await c.Echo(0), 0);
    assert.equal(await c.Echo(100000), 100000);
    await assert.rejects(Array.fromAsync(c.Range(1)), { code: 12 });
  });
}

test("one TLS port negotiates HTTP/1.1 and HTTP/2, verifying the peer", async (t) => {
  const cwd = mkdtempSync(join(tmpdir(), "triple-test-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-days",
      "1",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=DNS:localhost,IP:127.0.0.1",
      "-keyout",
      "key.pem",
      "-out",
      "cert.pem",
    ],
    { cwd, stdio: "ignore" },
  );
  const cert = readFileSync(join(cwd, "cert.pem"));
  const key = readFileSync(join(cwd, "key.pem"));
  const server = createServer().provide(api, impl);
  const target = await server.listen({ tls: { cert, key } });
  t.after(() => server.close(200));
  for (const transport of ["http", "http2", "grpc"]) {
    const c = createClient({ target, transport, tls: { ca: cert } });
    try {
      assert.equal(await c.bind(api).Echo(77), 77);
    } finally {
      c.close();
    }
  }
  const untrusted = createClient({ target });
  try {
    await assert.rejects(untrusted.bind(api).Echo(1), { code: 14 });
  } finally {
    untrusted.close();
  }
});
