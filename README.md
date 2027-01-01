# Dubbo TypeScript

Build [Apache Dubbo Triple](https://dubbo.apache.org/en/overview/reference/protocols/triple-spec/) consumers and providers in TypeScript. Share a service definition between both sides, call unary methods with promises, and process streams with `for await`.

Node.js 22.15+ · ESM · Core with zero runtime dependencies · [Quick start](#run-locally) · [Install from source](#install-from-source) · [CLI](#command-line) · [Guide](https://github.com/Lakehouse-Typescript/dubbo-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Run locally

Run these commands from the repository root.

```sh
npm ci
npm run demo
```

The [demo](examples/greeter.mjs) starts a provider on a free loopback port, prints `Hello, Ada!` and the numbers 1 through 3, then closes both sides. Run `npm pack` to build a tarball for another project.

## Define a service

```ts
import { createClient, createServer, defineService, json, unary } from "dubbo-typescript";

const greeter = defineService("demo.Greeter", {
  hello: unary(json<{ name: string }>(), json<{ text: string }>(), {
    name: "Hello",
    idempotent: true,
  }),
});

const server = createServer().provide(greeter, {
  hello: ({ name }) => ({ text: "Hello, " + name + "!" }),
});

const client = createClient({ target: await server.listen() });
try {
  const api = client.bind(greeter);
  const reply = await api.hello({ name: "Ada" }, { timeoutMs: 1500 });
  console.log(reply.text);
} finally {
  client.close();
  await server.close();
}
```

The local method `hello` maps to the case-sensitive path `/demo.Greeter/Hello`. Supply a parser to `json(parser)` for runtime validation. For a Protobuf service, use the schema as the shared contract.

## Generate a service from Protobuf

Run `npm run demo:protobuf` in this checkout. It generates message codecs and a typed `Greeter` service from [greeter.proto](examples/greeter.proto), compiles the [example](examples/protobuf.mts), and runs a binary unary call and a ProtoJSON stream against the same provider.

In an application with the package installed, add the optional Protobuf runtime and generate the bindings.

```sh
npm install buffers-protocol
npx dubbo-typescript generate -I proto -o generated greeter.proto
```

Import `Greeter` from `./generated/greeter_dubbo.js`. The generated service works with both `server.provide(Greeter, handlers)` and `client.bind(Greeter)`. Calls default to binary Protobuf. Pass `{ format: "json" }` on the client or an individual call for ProtoJSON. See the [generation guide](GUIDE.md#protobuf) for imports, retries and the protoc plugin.

## Choose a transport

| Client transport | Server listener | Payload | RPC modes |
| --- | --- | --- | --- |
| `grpc` (default) | `listen()` | Framed Protobuf or JSON over HTTP/2 | Unary, client streaming, server streaming, bidirectional |
| `http2` | `listen()` | Bare Protobuf or JSON over HTTP/2 | Unary |
| `http` | `listen({ protocol: "http" })` | Bare Protobuf or JSON over HTTP/1.1 | Unary |

Use `listen({ tls: { key, cert } })` to serve all three transports on one HTTPS port. The [guide](GUIDE.md) covers Java arguments, metadata, service discovery, load balancing, deadlines and shutdown.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `dubbo-typescript`.

With `buffers-protocol` installed, run `node dist/cli.js generate -I examples -o generated greeter.proto`. The standalone generator writes the bindings to `generated/`. With the package on your path, `protoc-gen-dubbo-ts --help` shows the equivalent compiler plugin invocation.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `dubbo-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

Run `npm run` to list the other tools. For example, `npm run --silent cli:protoc-gen-dubbo-ts -- --help` shows the options for `protoc-gen-dubbo-ts`.

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `dubbo-typescript` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/dubbo-typescript" --version
```

## Local verification

| Command | What it checks |
| --- | --- |
| `npm test` | Strict types, protocol behavior, lifecycle, TLS via OpenSSL, and all four RPC modes with gRPC-JS in both directions |
| `npm run test:package` | Clean tarball installation, standalone JavaScript and generated services in all four RPC modes |
| `npm run test:java` | Apache Dubbo Java 3.3.8 as a provider and consumer with Maven and JDK 17+ |
| `npm run test:stress` | 5,000 unary calls in batches of 100 and 256 ordered 128 KiB duplex messages |
| `npm run coverage` | Local line, branch and function coverage for the compiled library |

This independent implementation targets Dubbo 3 Triple. The Java check exercises binary Protobuf and ProtoJSON unary calls in both directions and Java-interface JSON arguments from Node over HTTP/1.1 and HTTP/2.
