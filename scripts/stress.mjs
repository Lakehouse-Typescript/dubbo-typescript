import assert from "node:assert/strict";
import {
  createClient,
  createServer,
  json,
  defineService,
  unary,
  bidi,
} from "dubbo-typescript";

const service = defineService("demo.Load", {
  echo: unary(json(), json()),
  stream: bidi(json(), json()),
});
const server = createServer().provide(service, {
  echo(value) {
    return value;
  },
  async *stream(values) {
    yield* values;
  },
});
const client = createClient({
  target: await server.listen(),
  timeoutMs: 60000,
});
const calls = client.bind(service);
try {
  for (let batch = 0; batch < 50; batch++) {
    await Promise.all(
      Array.from({ length: 100 }, async (_, index) => {
        const id = batch * 100 + index;
        assert.equal(await calls.echo(id), id);
      }),
    );
  }
  const payload = "x".repeat(128 * 1024);
  async function* source() {
    for (let id = 0; id < 256; id++) yield { id, payload };
  }
  let next = 0;
  for await (const value of calls.stream(source())) {
    assert.equal(value.id, next++);
    assert.equal(value.payload, payload);
  }
  assert.equal(next, 256);
  console.log(
    "5,000 unary calls and 256 ordered duplex messages (32 MiB each way) passed",
  );
} finally {
  client.close();
  await server.close();
}
