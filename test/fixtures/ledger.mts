import assert from "node:assert/strict";
import {
  createClient,
  createServer,
  type Implementation,
} from "dubbo-typescript";
import { Ledger, Audit } from "./v1/service_dubbo.js";
import { Entry_Value } from "./shared/records_pb.js";
import type { LedgerClient } from "./v1/service_pb.js";

const seen = new Set<string>();
const handlers: Implementation<typeof Ledger> = {
  read(value, context) {
    seen.add(context.format);
    return value;
  },
  async *list(value) {
    yield value;
    yield value;
  },
  async store(values) {
    let count = 0;
    for await (const value of values) {
      assert.equal(value.state, 1);
      count++;
    }
    return { count };
  },
  async *sync(values) {
    yield* values;
  },
};
const input = Entry_Value.create({
  entryId: 9223372036854775807n,
  payload: Uint8Array.of(0, 127, 255),
  state: 1,
});
async function* entries() {
  yield input;
  yield input;
}
function verify(value: Entry_Value) {
  assert.equal(value.entryId, input.entryId);
  assert.equal(value.state, 1);
  assert.deepEqual([...value.payload], [0, 127, 255]);
}
assert.equal(Ledger.methods.read.idempotent, true);
assert.equal(Audit.methods.save.idempotent, undefined);
const provider = createServer()
  .provide(Ledger, handlers)
  .provide(Audit, { save: () => ({ count: 1 }) });
const target = await provider.listen();
const http = await provider.listen({ protocol: "http" });
try {
  for (const transport of ["grpc", "http2", "http"] as const) {
    const client = createClient({
      target: transport === "http" ? http : target,
      transport,
      format: "json",
    });
    try {
      const api = client.bind(Ledger) satisfies LedgerClient;
      if (false) {
        // @ts-expect-error Read accepts an Entry.Value
        await api.read({ count: 1 });
        // @ts-expect-error Store accepts a stream
        await api.store(input);
        // @ts-expect-error List returns an async iterable
        const invalid: Promise<Entry_Value> = api.list(input);
        void invalid;
      }
      await Promise.all(
        (["proto", "json"] as const).map(async (format) => {
          verify(await api.read(input, { format }));
          assert.equal(
            (await client.bind(Audit).save(input, { format })).count,
            1,
          );
          if (transport !== "grpc") return;
          const replies = await Array.fromAsync(api.list(input, { format }));
          assert.equal(replies.length, 2);
          replies.forEach(verify);
          assert.equal((await api.store(entries(), { format })).count, 2);
          const synced = await Array.fromAsync(api.sync(entries(), { format }));
          assert.equal(synced.length, 2);
          synced.forEach(verify);
        }),
      );
      verify(await api.read(input));
    } finally {
      client.close();
    }
  }
  assert.deepEqual(seen, new Set(["proto", "json"]));
  const canonical = {
    entryId: "9223372036854775807",
    payload: "AH//",
    state: "POSTED",
  };
  const response = await fetch(http + "/ledger.v1.Ledger/Read", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify([canonical]),
  });
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), canonical);
  const exact = await fetch(http + "/ledger.v1.Ledger/Read", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: '  [ {"entry_id":9223372036854775807} ]  ',
  });
  assert.equal(exact.status, 200);
  assert.deepEqual(await exact.json(), { entryId: canonical.entryId });
} finally {
  await provider.close();
}
console.log("Ledger passed");
