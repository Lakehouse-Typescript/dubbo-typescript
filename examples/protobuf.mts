import assert from "node:assert/strict";
import { createClient, createServer } from "dubbo-typescript";
import { Greeter } from "./greeter_dubbo.js";
import { HelloRequest, type GreeterClient } from "./greeter_pb.js";

const server = createServer().provide(Greeter, {
  sayHello: ({ name }) => ({ message: "Hello, " + name }),
  async *sayHelloStream({ name }) {
    yield { message: "Welcome, " + name };
  },
});
const client = createClient({ target: await server.listen() });
try {
  const api = client.bind(Greeter) satisfies GreeterClient;
  const request = HelloRequest.create({ name: "Ada" });
  const reply = await api.sayHello(request);
  assert.equal(reply.message, "Hello, Ada");
  const replies = [];
  for await (const { message } of api.sayHelloStream(request, {
    format: "json",
  }))
    replies.push(message);
  assert.deepEqual(replies, ["Welcome, Ada"]);
  console.log(reply.message, replies[0]);
} finally {
  client.close();
  await server.close();
}
