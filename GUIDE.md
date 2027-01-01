# Using Triple services

[Project overview](README.md) · [Quick start](README.md#run-locally) · [CLI](README.md#command-line)

[Map methods to TypeScript](#map-methods-to-typescript) · [Protobuf](#protobuf) · [Java interfaces and HTTP calls](#java-interfaces-and-http-calls) · [Discovery and failover](#discovery-and-failover) · [Metadata and errors](#metadata-and-errors) · [Limits, TLS and shutdown](#limits-tls-and-shutdown)

## Map methods to TypeScript

A service name plus the method's wire name forms the HTTP path. Each method takes a request codec, a response codec, and an optional configuration object. The service definition determines both the provider's handler types and the consumer's call types.

| Factory | Consumer input | Consumer result | Provider result |
| --- | --- | --- | --- |
| `unary` | `I` | `Promise<O>` | `O` |
| `serverStream` | `I` | `AsyncIterable<O>` | `AsyncIterable<O>` |
| `clientStream` | `AsyncIterable<I>` | `Promise<O>` | `O` |
| `bidi` | `AsyncIterable<I>` | `AsyncIterable<O>` | `AsyncIterable<O>` |

Handlers can return promises of their results. Streams start on iteration. Each write waits for the transport before requesting more input. A bidirectional handler can reply while the consumer is still producing requests.

```ts
import { bidi, clientStream, defineService, json, type Implementation } from "dubbo-typescript";

const number = json((value) => {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  throw new TypeError("Expected a finite number");
});
const calculator = defineService("demo.Calculator", {
  sum: clientStream(number, number),
  double: bidi(number, number),
});
const handlers: Implementation<typeof calculator> = {
  async sum(values) {
    let total = 0;
    for await (const n of values) total += n;
    return total;
  },
  async *double(values, context) {
    for await (const n of values) {
      context.signal.throwIfAborted();
      yield n * 2;
    }
  },
};
```

Register with `server.provide(calculator, handlers)`. Call `client.bind(calculator).double(values)` with an async iterable and read replies using `for await`. Breaking out of the loop cancels the active RPC. Pass the handler's signal to downstream work so it can stop promptly.

## Protobuf

The [schema](examples/greeter.proto) defines the service once. Run `npm run demo:protobuf` in this checkout after `npm ci`. The [example](examples/protobuf.mts) uses the generated definition on both sides.

### Standalone generator

In an application with `dubbo-typescript` installed, save the schema as `proto/greeter.proto` and run the following commands.

```sh
npm install buffers-protocol
npx dubbo-typescript generate -I proto -o generated greeter.proto
```

The generator writes `greeter_pb.ts` for messages and `greeter_dubbo.ts` for services. Pass multiple schema names to generate several services, and repeat `-I` to add import roots. The output follows the schema directory layout and includes message modules for imported files. Use a dedicated output directory so regeneration can replace these files.

```ts
import { createClient, createServer } from "dubbo-typescript";
import { Greeter } from "./generated/greeter_dubbo.js";
import { HelloRequest } from "./generated/greeter_pb.js";

const server = createServer().provide(Greeter, {
  sayHello: ({ name }) => ({ message: "Hello, " + name }),
  async *sayHelloStream({ name }) {
    yield { message: "Welcome, " + name };
  },
});

const client = createClient({ target: await server.listen() });
try {
  const api = client.bind(Greeter);
  const request = HelloRequest.create({ name: "Ada" });
  console.log((await api.sayHello(request)).message);
  for await (const reply of api.sayHelloStream(request, { format: "json" })) {
    console.log(reply.message);
  }
} finally {
  client.close();
  await server.close();
}
```

The default transport supports all four method shapes. The generator takes streaming flags, input and output types, and the case-sensitive wire path directly from the schema. For a local method name it lowercases the first letter and adds a numeric suffix for collisions, `then`, or `__proto__`. Unary methods marked `IDEMPOTENT` or `NO_SIDE_EFFECTS` become eligible for the client's opt-in retry policy.

### Encoding

Generated methods default to `format: "proto"`. Set `format: "json"` in `createClient` for a ProtoJSON default. A per-call setting takes precedence. The same provider can serve both formats concurrently. Read `context.format` in a handler to see the request encoding.

[ProtoJSON](https://protobuf.dev/programming-guides/json/) preserves the schema's representation of 64-bit integers as decimal strings, bytes as base64 and enum values as names. The TypeScript handler receives the decoded message in both formats. Bare HTTP carries a single JSON argument inside an array. Framed gRPC carries the message itself.

For a hand-written service, `protobuf(codec)` adapts an object with `encode(value): Uint8Array` and `decode(bytes): T` for binary calls. To support both encodings with a registered `buffers-protocol` message, use `protoMessage("demo.v1.HelloRequest", HelloRequest)` from `dubbo-typescript/protobuf`. The core JSON APIs work independently of that optional package.

### protoc and programmatic generation

For an existing protoc workflow, install the same optional runtime and point protoc at the installed plugin. Create the output directory first.

```sh
mkdir -p generated
protoc -I proto --plugin=protoc-gen-dubbo-ts=./node_modules/.bin/protoc-gen-dubbo-ts \
  --dubbo-ts_out=generated greeter.proto
```

The plugin produces the same pair of TypeScript modules. In this checkout, `PROTOC=protoc npm run test:package` checks a clean installation with the compiler on your path.

Build tools can pass a linked `buffers-protocol` schema to `generateBindings(schema, { files: ["greeter.proto"] })` from `dubbo-typescript/codegen`. It returns an ordered array of `{ name, content }` objects for the caller to write. Omitting `files` selects application schemas in the linked set.

## Java interfaces and HTTP calls

Bare HTTP JSON uses a positional argument array. The default single-input method sends `[{ "name": "Ada" }]` for a request object. Set `positional: true` for a Java method with multiple arguments. The example below calls `String greet(String name, int count)` on a running Java Triple provider.

```ts
import { createClient, defineService, json, unary } from "dubbo-typescript";

const service = defineService("demo.Greeter", {
  greet: unary(json<[string, number]>(), json<string>(), { positional: true }),
});
const client = createClient({ transport: "http", target: "http://127.0.0.1:50051" });
try {
  const api = client.bind(service, { group: "blue", version: "2.0" });
  console.log(await api.greet(["Hello!", 2]));
} finally {
  client.close();
}
```

The same request with curl uses the Triple service headers.

```sh
curl http://127.0.0.1:50051/demo.Greeter/greet \
  -H 'content-type: application/json' \
  -H 'tri-protocol-version: 1' \
  -H 'tri-service-group: blue' \
  -H 'tri-service-version: 2.0' \
  -d '["Hello!",2]'
```

The provider selects the exact service, method, group, and version registered with `provide`. Use the same routing object in `bind`, `provide`, and registry registration. The Java fixture in `scripts/java` starts a temporary Dubbo provider when running `npm run test:java`.

## Discovery and failover

A target can be an origin, an array of endpoints, or a resolver called before each attempt. Use `https://` for TLS. The `http://` and `tri://` forms use cleartext. Supply the service name separately through the service definition.

```ts
import { createClient, MemoryRegistry } from "dubbo-typescript";

const registry = new MemoryRegistry();
const route = { group: "blue", version: "2.0" };
const withdraw = registry.register("demo.Greeter", {
  url: "https://greeter.example.org",
  weight: 2,
  tags: { region: "eu" },
}, route);

const client = createClient({
  target: registry.resolve,
  filter: (endpoint) => endpoint.tags?.region === "eu",
  balance: "leastActive",
  timeoutMs: 2000,
  retries: 1,
  retryDelayMs: 25,
});

// Use client.bind(service, route) for calls, then release both resources.
client.close();
withdraw();
```

For a distributed registry, implement `Discovery` as a function of the invocation and abort signal. Return current endpoints or a promise of them. The invocation carries the service, method, group and version. A weight of zero drains an endpoint. The default is smooth weighted round robin. `random` uses weights as probabilities. `leastActive` picks the least busy eligible origins and uses weighted round robin for ties.

Calls start with one attempt. Set `retries` to enable additional attempts for unary methods declared with `idempotent: true`. Only `UNAVAILABLE` triggers failover. Each retry prefers a fresh endpoint and doubles the delay. Discovery, backoff and all attempts share one deadline. Mark a method idempotent when repeating it has the same effect as calling it once.

## Metadata and errors

Set `metadata` on a client or a call. Call values take precedence. Use lowercase names, printable ASCII for text and a `Uint8Array` for keys ending in `-bin`. The framework manages transport and routing headers.

Read the first binary value with `context.metadata["trace-bin"]`. Use `getBinaryMetadata` and `setBinaryMetadata` to forward every value in order, including empty byte strings. Pass the original metadata object to the helpers so they can access the full sequence.

```ts
import { getBinaryMetadata, setBinaryMetadata } from "dubbo-typescript";

const trace = getBinaryMetadata(context.metadata, "trace-bin");
setBinaryMetadata(context.trailers, "trace-bin", trace);
```

A provider reads `context.metadata` and sets `context.headers` before yielding the first reply. Set `context.trailers` before returning. Use `onHeaders` and `onTrailers` on the consumer to observe each attempt. HTTP unary responses carry trailing metadata in headers prefixed with `trailer-`.

Use `authorize(context)` on the server to check each request before decoding. Throw `new RpcError(Status.PERMISSION_DENIED, "Access denied")` for a caller-visible error. Unexpected handler failures reach `onError(cause, context)` locally and produce a generic `INTERNAL` response. A streaming consumer can receive messages followed by an error, so keep the entire iteration inside the error handler.

## Limits, TLS and shutdown

| Option | Default | Scope |
| --- | --- | --- |
| `timeoutMs` | 30 seconds | Client, overridable per call |
| `maxTimeoutMs` | 5 minutes | Provider cap for a whole RPC |
| `maxMessageBytes` | 4 MiB | Each encoded and decompressed message, including the argument array for bare JSON |
| `maxConcurrentCalls` | 1,024 | Active handlers across all listeners on a server |
| `gzip` | false | Request compression. Peers negotiate response compression independently |
| `retries` | 0 | Additional eligible unary attempts |

Use `server.listen({ tls: { key, cert } })` with PEM material. Configure a private CA with `createClient({ target, tls: { ca } })`. For mutual TLS add `requestCert: true`, `rejectUnauthorized: true` and the client CA on the provider, and supply the client's certificate and key in the consumer TLS options.

Each server can own several listeners. The default loopback listener chooses a free port and returns its origin. Use `client.close()` to cancel active work and release pooled connections. Call `await server.close()` to drain existing calls for up to five seconds, or pass a grace period in milliseconds. A grace period of zero requests immediate shutdown.
