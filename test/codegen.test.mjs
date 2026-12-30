import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import {
  mkdtempSync,
  readFileSync,
  writeFileSync,
  rmSync,
  mkdirSync,
  existsSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  compileProtoFiles,
  parseProto,
  getWellKnownProtoSource,
  encodeMessage,
  decodeMessage,
  registerCompactFile,
  defaultRegistry,
} from "buffers-protocol";
import { generateBindings } from "dubbo-typescript/codegen";
import { protoMessage } from "dubbo-typescript/protobuf";
import {
  createServer,
  createClient,
  defineService,
  unary,
  protobuf,
  json,
  Status,
} from "dubbo-typescript";

function workspace(t) {
  const path = mkdtempSync(join(tmpdir(), "dubbo-ts-cli-"));
  t.after(() => rmSync(path, { recursive: true, force: true }));
  return path;
}
const cli = resolve("dist/cli.js");
const run = (cwd, args) =>
  spawnSync(process.execPath, [cli, ...args], { cwd, encoding: "utf8" });
const fixture = (name) =>
  parseProto(readFileSync("test/fixtures/" + name, "utf8"), name);
test("programmatic generation links sibling imports and maps all RPC modes deterministically", () => {
  const schema = compileProtoFiles([
    fixture("shared/records.proto"),
    fixture("v1/service.proto"),
  ]);
  const files = generateBindings(schema);
  assert.deepEqual(
    files.map((f) => f.name),
    ["shared/records_pb.ts", "v1/service_dubbo.ts", "v1/service_pb.ts"],
  );
  const service = files[1].content;
  assert.match(service, /from "\.\.\/shared\/records_pb.js"/);
  assert.match(service, /\$pb0\.Entry_Value/);
  for (const kind of ["unary", "serverStream", "clientStream", "bidi"])
    assert.ok(service.includes("$rpc." + kind + "("));
  assert.equal(service.match(/"idempotent":true/g)?.length, 1);
  assert.deepEqual(
    generateBindings(schema, {
      files: ["v1/service.proto", "v1/service.proto"],
    }),
    files,
  );
  assert.deepEqual(
    generateBindings(schema, { files: ["shared/records.proto"] }),
    [files[0]],
  );
  assert.throws(
    () => generateBindings(schema, { files: ["missing.proto"] }),
    /Unknown schema file/,
  );
});
test("nested type collisions, reserved words and promise-like method names get distinct bindings", () => {
  const schema = compileProtoFiles([
    parseProto(
      `syntax="proto3";
    message A { message B {} }
    message A_B {}
    message class {}
    service Switch {
      rpc Then(A.B) returns (A_B);
      rpc Message(class) returns (A.B);
      rpc message(A_B) returns (class);
    }`,
      "reserved.proto",
    ),
  ]);
  const code = generateBindings(schema)[0].content;
  assert.match(code, /"then_2":/);
  assert.match(code, /"message_2":/);
  assert.match(code, /"A.B", \$pb0.A_B\)/);
  assert.match(code, /"A_B", \$pb0.A_B_2\)/);
  assert.match(code, /"class", \$pb0.\$class\)/);
});
test("the CLI resolves imports, includes directly used well-known types and repeats cleanly", (t) => {
  const cwd = workspace(t);
  mkdirSync(join(cwd, "proto"));
  writeFileSync(
    join(cwd, "proto/common.proto"),
    'syntax="proto3"; message Id {string id = 1;}',
  );
  writeFileSync(
    join(cwd, "proto/api.proto"),
    `syntax="proto3";
    import "google/protobuf/empty.proto";
    import "common.proto";
    service Store { rpc Save(Id) returns(google.protobuf.Empty); }
  `,
  );
  const args = [
    "generate",
    "-Iproto",
    "--out-dir=out",
    "api.proto",
    "common.proto",
  ];
  for (let i = 0; i < 2; i++) {
    const result = run(cwd, args);
    assert.equal(result.status, 0, result.stderr);
    assert.ok(existsSync(join(cwd, "out/google/protobuf/empty_pb.ts")));
    assert.match(
      readFileSync(join(cwd, "out/api_dubbo.ts"), "utf8"),
      /\$pb1.Empty/,
    );
    assert.ok(existsSync(join(cwd, "out/common_pb.ts")));
  }
  assert.match(run(cwd, ["-h"]).stdout, /Usage:/);
});
test("generator errors name the input and leave the output directory clean", (t) => {
  const cwd = workspace(t);
  const cases = [
    [[], /Usage:/],
    [["generate", "missing.proto"], /Missing input file missing.proto/],
    [["generate", "input.proto"], /Missing import other.proto in input.proto/],
    [["generate", "-I"], /argument/i],
  ];
  writeFileSync(
    join(cwd, "input.proto"),
    'syntax="proto3"; import "other.proto";',
  );
  for (const [args, message] of cases) {
    const result = run(cwd, args);
    assert.equal(result.status, 1);
    assert.match(result.stderr, message);
  }
  writeFileSync(
    join(cwd, "input.proto"),
    'syntax="proto3"; import "../other.proto";',
  );
  assert.match(run(cwd, ["generate", "input.proto"]).stderr, /Invalid import/);
  assert.equal(existsSync(join(cwd, "input_pb.ts")), false);
});
test("protoc plugin handles help and version before decoding stdin", () => {
  const run = (flag) =>
    execFileSync(process.execPath, ["dist/protoc.js", flag], {
      encoding: "utf8",
      input: Buffer.from([0xff]),
    });
  const help = run("--help");
  assert.match(help, /^Usage: protoc-gen-dubbo-ts /);
  assert.equal(run("-h"), help);
  assert.match(run("--version").trim(), /^\d+\.\d+\.\d+/);
});

test("protoc plugin reads binary method options and returns diagnostics on its response channel", () => {
  const plugin = "google/protobuf/compiler/plugin.proto";
  const schema = compileProtoFiles([
    parseProto(getWellKnownProtoSource(plugin), plugin),
  ]);
  const descriptor = {
    name: "demo.proto",
    syntax: "proto3",
    package: "demo",
    messageType: [{ name: "Row" }],
    service: [
      {
        name: "DB",
        method: [
          {
            name: "Get",
            inputType: ".demo.Row",
            outputType: ".demo.Row",
            options: { idempotencyLevel: 1 },
          },
          {
            name: "Put",
            inputType: ".demo.Row",
            outputType: ".demo.Row",
            options: { idempotencyLevel: 0 },
          },
        ],
      },
    ],
  };
  function invoke(options) {
    const input = encodeMessage(
      schema,
      "google.protobuf.compiler.CodeGeneratorRequest",
      options,
    );
    const bytes = execFileSync(process.execPath, ["dist/protoc.js"], { input });
    return decodeMessage(
      schema,
      "google.protobuf.compiler.CodeGeneratorResponse",
      bytes,
    );
  }
  const result = invoke({
    fileToGenerate: ["demo.proto"],
    protoFile: [descriptor],
  });
  assert.equal(result.error, undefined);
  assert.equal(result.file.length, 2);
  assert.equal(result.file[0].content.match(/"idempotent":true/g)?.length, 1);
  assert.match(
    invoke({ parameter: "bogus" }).error,
    /Unknown Dubbo plugin option/,
  );
  assert.match(invoke({}).error, /Expected a .proto file/);
});
test("mixed-format RPCs preserve int64, bytes and negative zero across concurrent calls", async (t) => {
  const name = "precision.Record";
  registerCompactFile({
    name: "precision.proto",
    packageName: "precision",
    syntax: "proto3",
    messages: [
      {
        fullName: name,
        fields: [
          { name: "event_id", number: 1, type: "int64" },
          { name: "payload", number: 2, type: "bytes" },
          { name: "amount", number: 3, type: "double" },
        ],
      },
    ],
  });
  const binary = {
    encode: (value) => encodeMessage(defaultRegistry, name, value),
    decode: (bytes) => decodeMessage(defaultRegistry, name, bytes),
  };
  assert.throws(
    () => protoMessage("missing.Type", binary),
    /Unknown Protobuf message/,
  );
  const message = protoMessage(name, binary);
  const service = defineService("precision.Service", {
    echo: unary(message, message),
    binary: unary(protobuf(binary), protobuf(binary)),
    plain: unary(json(), json()),
  });
  const formats = [];
  const server = createServer().provide(service, {
    echo(record, context) {
      formats.push(context.format);
      return record;
    },
    binary: (x) => x,
    plain: (x) => x,
  });
  const http = await server.listen({ protocol: "http" });
  const client = createClient({
    target: await server.listen(),
    format: "json",
  });
  const api = client.bind(service);
  t.after(async () => {
    client.close();
    await server.close();
  });
  const input = {
    eventId: 9007199254740993n,
    payload: Uint8Array.of(255, 1),
    amount: -0,
  };
  const [first, second] = await Promise.all([
    api.echo(input),
    api.echo(input, { format: "proto" }),
  ]);
  for (const value of [first, second]) {
    assert.equal(value.eventId, input.eventId);
    assert.deepEqual([...value.payload], [255, 1]);
    assert.equal(value.amount, -0);
  }
  assert.deepEqual(formats.sort(), ["json", "proto"]);
  const request = (path, body) =>
    fetch(http + "/precision.Service/" + path, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
  const reply = await request(
    "echo",
    '\t[{"event_id":9007199254740993,"amount":-0.0}]\n',
  );
  assert.equal(reply.status, 200);
  const result = await reply.json();
  assert.equal(result.eventId, "9007199254740993");
  assert.equal(result.amount, -0);
  assert.equal(
    (await request("echo", '[{"eventId":"9223372036854775808"}]')).status,
    400,
  );
  assert.equal((await request("binary", "[{}]")).status, 415);
  await assert.rejects(api.binary(input), { code: Status.INVALID_ARGUMENT });
  await assert.rejects(api.plain(1, { format: "proto" }), {
    code: Status.INVALID_ARGUMENT,
  });
  assert.equal(await api.plain(1), 1);
});
