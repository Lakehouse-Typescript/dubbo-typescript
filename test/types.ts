import {
  json,
  unary,
  clientStream,
  serverStream,
  bidi,
  defineService,
  createClient,
  createServer,
  protobuf,
  type Implementation,
  type Client,
} from "../src/index.js";
const request = json<{ n: number }>();
const response = json<string>();
const api = defineService("test.Math", {
  read: unary(request, response),
  scan: serverStream(request, response),
  sum: clientStream(request, response),
  map: bidi(request, response),
});
const handlers: Implementation<typeof api> = {
  read: ({ n }) => String(n),
  async *scan({ n }, ctx) {
    ctx.headers["x-reply"] = "ok";
    yield String(n);
  },
  async sum(items) {
    let n = 0;
    for await (const item of items) n += item.n;
    return String(n);
  },
  async *map(items) {
    for await (const item of items) yield String(item.n);
  },
};
createServer().provide(api, handlers);
const client: Client<typeof api> = createClient({
  target: "http://localhost",
}).bind(api);
export const text: Promise<string> = client.read({ n: 1 });
export const stream: AsyncIterable<string> = client.scan({ n: 2 });
// @ts-expect-error read takes a number
client.read({ n: "1" });
// @ts-expect-error sum requires an asynchronous stream
client.sum({ n: 1 });
// @ts-expect-error scan yields strings
export const bad: AsyncIterable<number> = client.scan({ n: 1 });
// @ts-expect-error handler must return a string
createServer().provide(api, { ...handlers, read: () => 1 });
const wire = protobuf({
  encode: (value: number) => Uint8Array.of(value),
  decode: (b: Uint8Array) => b[0]!,
});
export const binary = defineService("test.Wire", { read: unary(wire, wire) });
