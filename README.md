# effect-grpc

[![CI](https://github.com/bastikohn/effect-grpc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/bastikohn/effect-grpc/actions/workflows/ci.yml)
[![npm version](https://img.shields.io/npm/v/@effect-grpc/effect-grpc.svg)](https://www.npmjs.com/package/@effect-grpc/effect-grpc)
[![npm next](https://img.shields.io/npm/v/@effect-grpc/effect-grpc/next.svg?label=npm%40next)](https://www.npmjs.com/package/@effect-grpc/effect-grpc?activeTab=versions)
[![license](https://img.shields.io/npm/l/@effect-grpc/effect-grpc.svg)](LICENSE)

Native gRPC clients and servers for [Effect](https://effect.website): all four
method kinds as `Effect`s and `Stream`s, generated from your `.proto` files at
build time.

```ts
// Server: implement the generated service definition.
const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
  watchUsers: ({ tenantId }) => userEvents(tenantId),
});

NodeRuntime.runMain(
  Layer.launch(
    GrpcNodeServer.layer({
      host: "0.0.0.0",
      port: 50051,
      services: [UserServiceLive],
    }),
  ),
);

// Client: a generated Context.Service.
const program = Effect.gen(function* () {
  const users = yield* UserServiceClient;
  const { user } = yield* users.getUser({ id: "123" });
}).pipe(
  Effect.provide(UserServiceClient.layer),
  Effect.provide(
    GrpcNodeClient.layerProtocol({ baseUrl: "http://localhost:50051" }),
  ),
);

// Tests: the same client, no network.
const UsersTest = UserServiceClient.layerTest({
  getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
});
```

See [getting started](docs/users/getting-started.md) for the full walkthrough.

## Packages

- [`@effect-grpc/effect-grpc`](packages/effect-grpc): the runtime — service
  definitions, clients, servers, the Node transport, status and metadata.
- [`@effect-grpc/protoc-gen-effect-grpc`](packages/protoc-gen-effect-grpc):
  the build-time protobuf plugin.

## Examples

Private workspace packages under `examples/`:

- `simple-proto`, `simple-server`, `simple-client`: two demo protos (a simple
  unary/server-streaming service and a feature showcase covering client- and
  bidi-streaming methods, richer field shapes and well-known types) with a
  native gRPC server and client.

## Roadmap

Shipped:

- [x] All four gRPC method kinds: unary, server-streaming, client-streaming,
      and bidi-streaming.
- [x] Build-time `.proto` code generation with Buf/protoc
      (`protoc-gen-effect-grpc`).
- [x] TLS and mTLS on server and client.
- [x] Bearer authentication via `GrpcAuth` with static and auto-refreshing
      token layers.
- [x] Custom client interceptors and per-call/default timeouts.
- [x] Custom server interceptors (native connect `Interceptor`s on
      `GrpcNodeServer`) and a per-call handler context:
      method identity, the call signal, the remaining deadline, and typed
      values set by interceptors (see
      [server context](docs/users/server-context.md)).
- [x] gRPC health checking protocol (`grpc.health.v1`) via `GrpcHealth`.
- [x] gRPC server reflection (`grpc.reflection.v1`) via `GrpcReflection`.
- [x] In-memory protocol and generated `layerTest` for network-free tests.
- [x] OpenTelemetry tracing and metrics for clients and servers
      (semconv spans and duration histograms, exporter-agnostic; see
      [observability](docs/users/observability.md)).
- [x] Published beta releases: `0.1.x` (Effect v3, npm `latest`) and
      `1.0.0-beta.x` (Effect v4, npm `next`).

Planned:

- [ ] Client retry policies.
- [ ] gRPC-Web support.
- [ ] Track Effect v4 to a stable release and drop the beta pin.
- [ ] Stable `1.0.0` release from the main (v4) line.

Runtime `.proto` loading stays out of scope: code generation is build-time by
design.

## Development

```sh
pnpm install
pnpm build
pnpm test:unit
pnpm demo:generate
```

Run the demo server in one terminal:

```sh
pnpm demo:server
```

Run demo clients in another terminal:

```sh
pnpm demo:client -- get-user --id 123
pnpm demo:client -- get-user --id missing
pnpm demo:client -- watch-users --tenant-id demo --count 3
```

The public contributor commands intentionally stay on `pnpm`. Some scripts use
Vite+ internally for linting, formatting, and workspace task orchestration.

Type checking uses stable TypeScript 7.0.2 via `pnpm typecheck` and `pnpm exec tsc`.
The `@typescript/native` dependency aliases the official `typescript` package.
The `typescript` dependency aliases Microsoft's `@typescript/typescript6`
compatibility package because TSTyche and tsdown's declaration generator still
require the JavaScript compiler API. The locked compatibility package version
is 6.0.2, whose compiler API reports 6.0.3. `pnpm test:types` therefore runs on
TypeScript 6.0.3; generated-code tests use TypeScript 7. The package consumer
smoke test compiles installed tarballs and freshly generated code with both
TypeScript 5.9.3 (the minimum supported consumer version, matching the previous
workspace compiler) and 7.0.2. It also asserts and logs the native CLI and
compiler API versions actually resolved by the tooling. The existing Effect
language-service plugin works with the
TypeScript 6 editor service; the native TypeScript 7 editor service does not load
JavaScript plugins. See Microsoft's
[side-by-side setup](https://devblogs.microsoft.com/typescript/announcing-typescript-7-0/#running-side-by-side-with-typescript-6-0).

## Code Generation

`.proto` files are consumed at build time. `@bufbuild/protoc-gen-es` generates
protobuf-es descriptors and message types, and
`protoc-gen-effect-grpc` generates Effect schemas, one typed service definition
per service, and a client class for it. Servers need no generated code: handlers
are checked against the service definition.

Unsupported method kinds and protobuf field shapes fail codegen with a clear
error. See [limitations](docs/users/limitations.md) for the current support
policy.

### Generating from your own `.proto` files

Codegen runs through [Buf](https://buf.build). See the
[`protoc-gen-effect-grpc` README](packages/protoc-gen-effect-grpc/README.md)
for the install line, the `buf.yaml`/`buf.gen.yaml` recipe, and the generator
options.

## Docs

- [Getting started](docs/users/getting-started.md)
- [Server call context and interceptors](docs/users/server-context.md)
- [Observability](docs/users/observability.md)
- [Current limitations](docs/users/limitations.md)
- [Architecture](docs/contributors/architecture.md)
- [Protocol bridge](docs/contributors/protocol-bridge.md)

## Releases

Releases are managed with Changesets. Add a changeset for user-visible changes
to published packages, then merge the generated `Version packages` PR.
