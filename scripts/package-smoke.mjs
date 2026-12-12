import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const require = createRequire(import.meta.url);
const consumerCompilers = {
  typescript: "5.9.3",
  "@typescript/native": "7.0.2",
};
const packageNames = [
  "@effect-grpc/effect-grpc",
  "@effect-grpc/protoc-gen-effect-grpc",
];
const effectVersion = readWorkspaceCatalogVersion("effect");
const workDir = mkdtempSync(join(tmpdir(), "effect-grpc-package-smoke-"));
const packDir = join(workDir, "pack");
const consumerDir = join(workDir, "consumer");

const run = (command, args, cwd) => {
  execFileSync(command, args, {
    cwd,
    stdio: "inherit",
    env: { ...process.env, CI: "1" },
  });
};

function readWorkspaceCatalogVersion(name) {
  const workspace = readFileSync(join(root, "pnpm-workspace.yaml"), "utf8");
  const catalog = workspace.match(/^catalog:\n(?<body>(?:  .+\n?)+)/m);
  const range = catalog?.groups?.body.match(
    new RegExp(`^  ${name}: (?<range>\\S+)`, "m"),
  )?.groups?.range;

  if (!range) {
    throw new Error(`Missing ${name} catalog version in pnpm-workspace.yaml`);
  }

  return range;
}

try {
  const nativeVersion = require("@typescript/native/package.json").version;
  const cliVersion = execFileSync("pnpm", ["exec", "tsc", "--version"], {
    cwd: root,
    encoding: "utf8",
  }).trim();
  assert.match(nativeVersion, /^7\./);
  assert.equal(cliVersion, `Version ${nativeVersion}`);
  console.log(`Workspace native CLI: ${cliVersion}`);

  const apiVersion = require("typescript").version;
  assert.equal(apiVersion, "6.0.3");
  console.log(
    `Compiler API: ${apiVersion} (@typescript/typescript6 package ${require("typescript/package.json").version})`,
  );
  for (const tool of ["tstyche", "tsdown"]) {
    const toolRequire = createRequire(require.resolve(tool));
    const toolApiVersion = toolRequire("typescript").version;
    assert.equal(toolApiVersion, apiVersion);
    console.log(`${tool} compiler API: ${toolApiVersion}`);
  }

  mkdirSync(packDir, { recursive: true });
  mkdirSync(consumerDir, { recursive: true });

  run(
    "pnpm",
    [
      "--filter",
      "@effect-grpc/effect-grpc",
      "--filter",
      "@effect-grpc/protoc-gen-effect-grpc",
      "build",
    ],
    root,
  );

  for (const packageName of packageNames) {
    run(
      "pnpm",
      ["--filter", packageName, "pack", "--pack-destination", packDir],
      root,
    );
  }

  const tarballPaths = readdirSync(packDir)
    .filter((file) => file.endsWith(".tgz"))
    .map((file) => join(packDir, file));

  if (tarballPaths.length !== packageNames.length) {
    throw new Error(
      `Expected ${packageNames.length} package tarballs in ${packDir}`,
    );
  }

  const runtimeTarballPath = tarballPaths.find((file) =>
    file.includes("effect-grpc-effect-grpc-"),
  );
  const codegenTarballPath = tarballPaths.find((file) =>
    file.includes("effect-grpc-protoc-gen-effect-grpc-"),
  );

  if (!runtimeTarballPath || !codegenTarballPath) {
    throw new Error(`Missing expected package tarballs in ${packDir}`);
  }

  writeFileSync(
    join(consumerDir, "package.json"),
    JSON.stringify(
      {
        private: true,
        type: "module",
        dependencies: {
          "@effect-grpc/effect-grpc": `file:${runtimeTarballPath}`,
          "@effect-grpc/protoc-gen-effect-grpc": `file:${codegenTarballPath}`,
          "@bufbuild/buf": "^1.60.0",
          "@bufbuild/protobuf": "^2.0.0",
          "@bufbuild/protoc-gen-es": "^2.0.0",
          "@connectrpc/connect": "^2.0.0",
          "@connectrpc/connect-node": "^2.0.0",
          effect: effectVersion,
          typescript: consumerCompilers.typescript,
          "@typescript/native": `npm:typescript@${consumerCompilers["@typescript/native"]}`,
        },
        pnpm: {
          onlyBuiltDependencies: ["msgpackr-extract"],
          overrides: {
            "@effect-grpc/effect-grpc": `file:${runtimeTarballPath}`,
          },
        },
      },
      null,
      2,
    ),
  );
  mkdirSync(join(consumerDir, "proto/demo/v1"), { recursive: true });
  writeFileSync(
    join(consumerDir, "buf.yaml"),
    `version: v2
modules:
  - path: proto
`,
  );
  writeFileSync(
    join(consumerDir, "buf.gen.yaml"),
    `version: v2
clean: true
plugins:
  - local: protoc-gen-es
    out: src/generated
    opt:
      - target=ts
      - import_extension=js
  - local: protoc-gen-effect-grpc
    out: src/generated
    opt:
      - target=ts
      - import_extension=js
`,
  );
  writeFileSync(
    join(consumerDir, "proto/demo/v1/user_service.proto"),
    `syntax = "proto3";

package demo.v1;

import "google/protobuf/timestamp.proto";

service UserService {
  rpc GetUser(GetUserRequest) returns (GetUserResponse);
  rpc UploadUsers(stream User) returns (GetUserResponse);
}

message GetUserRequest {
  string id = 1;
}

message GetUserResponse {
  User user = 1;
}

// Recursive, with a field whose encoded side differs from its decoded one.
message User {
  string id = 1;
  string name = 2;
  User manager = 3;
  repeated User reports = 4;
  google.protobuf.Timestamp joined_at = 5;
}
`,
  );
  writeFileSync(
    join(consumerDir, "smoke.ts"),
    `import { Effect, Layer, Stream } from "effect";
import { GrpcServer, GrpcStatusError } from "@effect-grpc/effect-grpc";
import { GrpcNodeClient, GrpcNodeServer } from "@effect-grpc/effect-grpc/node";
import { plugin } from "@effect-grpc/protoc-gen-effect-grpc";
import { UserService, UserServiceClient } from "./src/generated/demo/v1/user_service_effect_grpc.js";

const error = GrpcStatusError.notFound("missing");
const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: (request) => Effect.succeed({
    user: {
      id: request.id,
      name: "Demo User",
      reports: [{ id: "2", name: "Report", reports: [], joinedAt: new Date(0) }]
    }
  }),
  uploadUsers: (requests) => Stream.runCollect(requests).pipe(
    Effect.map((users) => ({ user: users[0] }))
  )
});
const serverLayer = GrpcNodeServer.layer({
  host: "127.0.0.1",
  port: 50051,
  services: [UserServiceLive]
});
const clientLayer = UserServiceClient.layer.pipe(
  Layer.provide(
    GrpcNodeClient.layerProtocol({ baseUrl: "http://127.0.0.1:50051" })
  )
);

console.log(error.code, Boolean(plugin), serverLayer, clientLayer);
`,
  );
  writeFileSync(
    join(consumerDir, "runtime-smoke.mjs"),
    `import runtimePackage from "@effect-grpc/effect-grpc/package.json" with { type: "json" };
import codegenPackage from "@effect-grpc/protoc-gen-effect-grpc/package.json" with { type: "json" };
import * as runtime from "@effect-grpc/effect-grpc";
import * as runtimeNode from "@effect-grpc/effect-grpc/node";
import * as codegen from "@effect-grpc/protoc-gen-effect-grpc";

const assert = (condition, message) => {
  if (!condition) {
    throw new Error(message);
  }
};

const assertWorkspaceFree = (pkg) => {
  const invalidPrefixes = ["workspace:", "catalog:"];
  for (const section of [
    "dependencies",
    "peerDependencies",
    "optionalDependencies",
    "devDependencies",
  ]) {
    for (const [name, range] of Object.entries(pkg[section] ?? {})) {
      assert(
        !invalidPrefixes.some((prefix) => String(range).startsWith(prefix)),
        \`\${pkg.name} publishes \${section}.\${name} with invalid range \${range}\`,
      );
    }
  }
};

const assertImportFails = async (specifier) => {
  try {
    await import(specifier);
  } catch {
    return;
  }
  throw new Error(\`Expected import to fail: \${specifier}\`);
};

assert(runtime.GrpcClient, "missing GrpcClient root export");
assert(runtime.GrpcServer, "missing GrpcServer root export");
assert(runtime.GrpcService, "missing GrpcService root export");
assert(runtime.GrpcStatusError, "missing GrpcStatusError root export");
assert(!("GrpcNodeServer" in runtime), "Node-only module leaked into the root export");
assert(runtimeNode.GrpcNodeClient, "missing GrpcNodeClient /node export");
assert(runtimeNode.GrpcNodeServer, "missing GrpcNodeServer /node export");
assert(codegen.plugin, "missing plugin root export");
assert(runtimePackage.name === "@effect-grpc/effect-grpc", "runtime package.json import failed");
assert(codegenPackage.name === "@effect-grpc/protoc-gen-effect-grpc", "codegen package.json import failed");
assertWorkspaceFree(runtimePackage);
assertWorkspaceFree(codegenPackage);
await assertImportFails("@effect-grpc/effect-grpc/internal/codec");
await assertImportFails("@effect-grpc/protoc-gen-effect-grpc/generate");
await assertImportFails("@effect-grpc/protoc-gen-effect-grpc/internal/plugin");
`,
  );
  writeFileSync(
    join(consumerDir, "tsconfig.json"),
    JSON.stringify(
      {
        compilerOptions: {
          target: "ESNext",
          module: "ESNext",
          moduleResolution: "Bundler",
          strict: true,
          skipLibCheck: true,
        },
        include: ["smoke.ts"],
      },
      null,
      2,
    ),
  );

  run("pnpm", ["install", "--ignore-scripts"], consumerDir);
  run("node", ["runtime-smoke.mjs"], consumerDir);
  run("pnpm", ["exec", "protoc-gen-effect-grpc", "--version"], consumerDir);
  run("pnpm", ["exec", "buf", "generate"], consumerDir);
  for (const [name, version] of Object.entries(consumerCompilers)) {
    const compilerDir = join(consumerDir, "node_modules", name);
    const compilerPackage = JSON.parse(
      readFileSync(join(compilerDir, "package.json"), "utf8"),
    );
    const compiler = join(compilerDir, compilerPackage.bin.tsc);
    const actualVersion = execFileSync(
      process.execPath,
      [compiler, "--version"],
      {
        cwd: consumerDir,
        encoding: "utf8",
      },
    ).trim();
    assert.equal(actualVersion, `Version ${version}`);
    console.log(`Packed-package consumer: ${actualVersion}`);
    run(process.execPath, [compiler, "--noEmit"], consumerDir);
  }
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
