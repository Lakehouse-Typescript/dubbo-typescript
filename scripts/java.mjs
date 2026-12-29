import { spawn, execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { createServer as tcp } from "node:net";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import {
  createClient,
  createServer,
  defineService,
  unary,
  json,
} from "dubbo-typescript";

const cwd = fileURLToPath(new URL("./java/", import.meta.url));
execFileSync(
  "mvn",
  [
    "-q",
    "compile",
    "dependency:build-classpath",
    "-Dmdep.outputFile=target/classpath",
  ],
  { cwd, stdio: "inherit" },
);
const root = fileURLToPath(new URL("../", import.meta.url));
execFileSync(
  process.execPath,
  [
    "dist/cli.js",
    "generate",
    "-I",
    "scripts/java",
    "-o",
    "scripts/java/target/generated-ts",
    "echo.proto",
  ],
  { cwd: root },
);
execFileSync(root + "node_modules/.bin/tsc", ["-p", "scripts/java"], {
  cwd: root,
  stdio: "inherit",
});
const { Echo: echo } = await import("./java/target/js/echo_dubbo.js");
const greeter = defineService("demo.Greeter", {
  greet: unary(json(), json(), { positional: true }),
});
const formats = [];
function respond({ value }, context) {
  formats.push(context.format);
  return { value: "TypeScript " + value };
}
const provider = createServer({ onError: console.error }).provide(echo, {
  echo: respond,
  echoJson: respond,
});
const origin = await provider.listen();
const socket = tcp().listen(0, "127.0.0.1");
await once(socket, "listening");
const port = socket.address().port;
socket.close();
await once(socket, "close");
const java = process.env.JAVA_HOME
  ? process.env.JAVA_HOME + "/bin/java"
  : "java";
const child = spawn(
  java,
  [
    "-cp",
    "target/classes:" + readFileSync(cwd + "target/classpath", "utf8").trim(),
    "demo.Peer",
    String(port),
    new URL(origin).port,
  ],
  { cwd },
);
const exit = once(child, "exit");
let log = "";
child.stderr.on("data", (data) => {
  log = (log + data).slice(-12000);
});
const target = "http://127.0.0.1:" + port;
try {
  const ready = new Promise((resolve, reject) => {
    let out = "";
    child.stdout.on("data", (data) => {
      out += data;
      if (out.includes("READY")) resolve();
    });
    child.once("error", reject);
    child.once("exit", () => reject(new Error("Java provider exited\n" + log)));
  });
  const timeout = setTimeout(() => child.kill(), 60000);
  try {
    await ready;
  } finally {
    clearTimeout(timeout);
  }
  assert.deepEqual(formats, ["proto", "json"]);
  for (const transport of ["http", "http2", "grpc"]) {
    const client = createClient({ target, transport, timeoutMs: 8000 });
    try {
      if (transport === "grpc") {
        const api = client.bind(echo);
        assert.equal((await api.echo({ value: "世界" })).value, "Java 世界");
        assert.equal(
          (await api.echoJson({ value: "世界" }, { format: "json" })).value,
          "Java 世界",
        );
      } else
        assert.equal(
          await client
            .bind(greeter, { group: "blue", version: "2.0" })
            .greet(["Hello!", 2]),
          "Hello!Hello!",
        );
      console.log(transport + " passed");
    } finally {
      client.close();
    }
  }
  console.log("Java to TypeScript and TypeScript to Java passed");
} finally {
  child.stdin.end("\n");
  const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
  try {
    await exit;
  } finally {
    clearTimeout(timer);
    await provider.close();
  }
}
