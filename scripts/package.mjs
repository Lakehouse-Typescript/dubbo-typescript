import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  cpSync,
  existsSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";

const cwd = mkdtempSync(join(tmpdir(), "triple-package-"));
const run = (file, args) =>
  execFileSync(file, args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  });
try {
  const output = execFileSync(
    "npm",
    ["pack", "--pack-destination", cwd, "--json", "--silent"],
    { encoding: "utf8" },
  );
  const [pack] = JSON.parse(output);
  assert.ok(pack.files.some((f) => f.path === "dist/index.d.ts"));
  assert.ok(
    pack.files.every(
      (f) => !f.path.startsWith("test/") && !f.path.startsWith("scripts/"),
    ),
  );
  writeFileSync(
    join(cwd, "package.json"),
    JSON.stringify({ type: "module", private: true }),
  );
  const install = (...deps) =>
    run("npm", [
      "install",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "--prefer-offline",
      ...deps,
    ]);
  install("./" + pack.filename);
  assert.equal(existsSync(join(cwd, "node_modules/buffers-protocol")), false);
  const cli = join(cwd, "node_modules/.bin/dubbo-typescript");
  assert.match(run(cli, ["--help"]), /generate/);
  const examples = join(cwd, "node_modules/dubbo-typescript/examples");
  for (const file of ["greeter.mjs", "greeter.proto", "protobuf.mts"])
    copyFileSync(join(examples, file), join(cwd, file));
  assert.equal(
    run(process.execPath, ["greeter.mjs"]).trim(),
    "Hello, Ada!\n1\n2\n3",
  );
  install("buffers-protocol@>=0.4", "@types/node@>=22.15");
  cpSync(resolve("test/fixtures"), cwd, { recursive: true });
  const inputs = ["greeter.proto", "v1/service.proto"];
  if (process.env.PROTOC) {
    run(process.env.PROTOC, [
      "--plugin=protoc-gen-dubbo-ts=" +
        join(cwd, "node_modules/.bin/protoc-gen-dubbo-ts"),
      "--dubbo-ts_out=.",
      "-I.",
      ...inputs,
    ]);
  } else {
    run(cli, ["generate", "-I", ".", "-o", ".", ...inputs]);
  }
  writeFileSync(
    join(cwd, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        types: ["node"],
        module: "NodeNext",
        target: "ES2023",
        lib: ["ES2024", "ESNext.Array"],
        declaration: true,
        outDir: "out",
        noEmitOnError: true,
      },
    }),
  );
  execFileSync(resolve("node_modules/.bin/tsc"), ["-p", "."], {
    cwd,
    stdio: "inherit",
  });
  assert.equal(
    run(process.execPath, ["out/protobuf.mjs"]).trim(),
    "Hello, Ada Welcome, Ada",
  );
  assert.equal(
    run(process.execPath, ["out/ledger.mjs"]).trim(),
    "Ledger passed",
  );
  console.log(
    pack.filename +
      " passed clean installation, JSON and generated Protobuf (" +
      pack.size +
      " bytes)",
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
