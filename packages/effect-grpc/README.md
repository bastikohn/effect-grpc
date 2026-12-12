# @effect-grpc/effect-grpc

[![npm version](https://img.shields.io/npm/v/@effect-grpc/effect-grpc.svg)](https://www.npmjs.com/package/@effect-grpc/effect-grpc)
[![license](https://img.shields.io/npm/l/@effect-grpc/effect-grpc.svg)](https://github.com/bastikohn/effect-grpc/blob/main/LICENSE)

Native gRPC clients and servers for [Effect](https://effect.website). Pairs
with the build-time generator
[`@effect-grpc/protoc-gen-effect-grpc`](https://www.npmjs.com/package/@effect-grpc/protoc-gen-effect-grpc),
which turns `.proto` services into typed service definitions — schemas plus
the protobuf-es descriptor — from which this package derives clients and
server handlers. No runtime `.proto` loading.

## Install

```sh
pnpm add @effect-grpc/effect-grpc@next @bufbuild/protobuf @connectrpc/connect @connectrpc/connect-node effect
```

`@bufbuild/protobuf`, `@connectrpc/connect`, and `effect` are peer
dependencies. So is `@connectrpc/connect-node`, which only the
`@effect-grpc/effect-grpc/node` entry needs: leave it out where you use the
package root alone, and keep its version equal to `@connectrpc/connect`'s. This package is ESM-only and requires Node.js >= 22.
TypeScript consumers require TypeScript >= 5.9.3; CI verifies packed packages
and generated clients with TypeScript 5.9.3 and 7.0.2.

> [!NOTE]
> The current prerelease line targets stable Effect v4 (`effect@^4.2.1`).
> `@effect/platform-node`, which the examples use to run programs, needs
> Node >= 22.19.
> Until `1.0.0` is out, install from the `next` dist-tag. The `0.1.x` line on
> `latest` is built on Effect v3 and is no longer maintained.

The package root is portable — it has no Node dependencies, so generated
clients also run in browsers and edge runtimes over any connect transport
(`GrpcClient.layerProtocolConnect`). The native HTTP/2 client and server live
in `@effect-grpc/effect-grpc/node`.

## Quickstart

Generate code from your `.proto` files first (see
[getting started](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/getting-started.md)).
Then implement and serve a service:

```ts
import { NodeRuntime } from "@effect/platform-node";
import { GrpcServer } from "@effect-grpc/effect-grpc";
import { GrpcNodeServer } from "@effect-grpc/effect-grpc/node";
import { Effect, Layer } from "effect";

import { UserService } from "./generated/demo/v1/user_service_effect_grpc.js";

const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
  watchUsers: ({ tenantId }) => userEvents(tenantId),
});

const ServerLive = GrpcNodeServer.layer({
  host: "127.0.0.1",
  port: 50051,
  services: [UserServiceLive],
});

NodeRuntime.runMain(Layer.launch(ServerLive));
```

And call it with the generated client:

```ts
import { GrpcNodeClient } from "@effect-grpc/effect-grpc/node";
import { Effect, Layer } from "effect";

import { UserServiceClient } from "./generated/demo/v1/user_service_effect_grpc.js";

const UsersLive = UserServiceClient.layer.pipe(
  Layer.provide(
    GrpcNodeClient.layerProtocol({ baseUrl: "http://127.0.0.1:50051" }),
  ),
);

const program = Effect.gen(function* () {
  const users = yield* UserServiceClient;
  const { user } = yield* users.getUser({ id: "123" });
  return user;
}).pipe(Effect.provide(UsersLive));
```

In tests, swap the network for handlers:

```ts
const UsersTest = UserServiceClient.layerTest({
  getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
});
```

## Features

- All four gRPC method kinds as `Effect`s and `Stream`s, with deadlines,
  cancellation and backpressure bridged in both directions.
- One typed service definition per `.proto` service; clients and handler
  types are derived from it, so there is no generated behaviour to maintain.
- In-memory protocol for tests that runs the same handlers a server runs.
- TLS and mTLS on both sides (`tls` on `GrpcNodeServer` and `GrpcNodeClient`).
- Bearer authentication via `GrpcAuth`: a per-request `authorization` header
  interceptor plus static and auto-refreshing token layers.
- Health checking (`GrpcHealth`) and server reflection (`GrpcReflection`).
- Client and server connect interceptors, and a per-call handler context with
  the method identity, the call signal, the remaining deadline, and typed
  values interceptors attach.
- OpenTelemetry-semconv tracing and metrics on both sides.

## Error model

RPCs fail with `GrpcStatusError`, a `Data.TaggedError`. Failures
coming off the wire are built from the peer's connect error by
`GrpcStatusError.fromConnectError`, and handler failures are turned back into
one by `GrpcStatusError.toConnectError`, so both ends see the same status code,
message, and metadata. Discriminate them by their `_tag`
(`"GrpcStatusError"`), e.g. with `Effect.catchTag`.

User metadata keys beginning with `x-effect-grpc-` are reserved for runtime
control and are rejected by clients. Metadata also follows the gRPC
`-bin` convention: `-bin` keys carry a `Uint8Array` (base64 on the wire, decoded
back to bytes for the handler), every other key a printable-ASCII `string`. A
value that contradicts its key fails the call with `invalid_argument`.

## Documentation

- [Getting started](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/getting-started.md)
  — codegen, servers, clients, testing, TLS/mTLS, authentication, health,
  reflection.
- [Server call context and interceptors](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/server-context.md)
- [Observability](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/observability.md)
- [Current limitations](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/limitations.md)
- [Repository](https://github.com/bastikohn/effect-grpc)

## License

[Apache-2.0](https://github.com/bastikohn/effect-grpc/blob/main/LICENSE)
