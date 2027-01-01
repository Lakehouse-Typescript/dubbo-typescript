// Run `npm run demo` from the repository root.

import {
  createClient,
  createServer,
  defineService,
  json,
  unary,
  serverStream,
} from "dubbo-typescript";

const greeter = defineService("demo.Greeter", {
  hello: unary(json(), json(), { name: "Hello", idempotent: true }),
  count: serverStream(json(), json(), { name: "Count" }),
});

const server = createServer().provide(greeter, {
  hello: ({ name }) => ({ text: "Hello, " + name + "!" }),
  async *count({ to }) {
    for (let n = 1; n <= to; n++) yield { n };
  },
});
const client = createClient({ target: await server.listen() });
try {
  const api = client.bind(greeter);
  console.log((await api.hello({ name: "Ada" })).text);
  for await (const { n } of api.count({ to: 3 })) console.log(n);
} finally {
  client.close();
  await server.close();
}
