# Getting Started

`effect-grpc` gives you native gRPC clients and servers as ordinary Effect
code. A protobuf plugin turns each `.proto` service into a **typed service
definition** — the protobuf-es descriptor paired with one Effect `Schema` per
message — and the runtime derives everything else from it: a client whose
methods return `Effect`s and `Stream`s, and a typed shape for the handlers that
implement it.

Use Node.js >= 22.19 and TypeScript >= 5.9.3.

## 1. Generate code

Codegen runs at build time through [Buf](https://buf.build): `protoc-gen-es`
emits the protobuf-es messages and descriptors, `protoc-gen-effect-grpc` the
schemas, service definitions and clients. The
[plugin README](../../packages/protoc-gen-effect-grpc/README.md) has the
install line and the `buf.gen.yaml` recipe.

For this service

```proto
service UserService {
  rpc GetUser(GetUserRequest) returns (GetUserResponse);
  rpc WatchUsers(WatchUsersRequest) returns (stream UserEvent);
}
```

the generated `user_service_effect_grpc.ts` exports a schema per message
(`GetUserRequest`, `User`, ... — each also a type of the same name), the
service definition `UserService`, and the client `UserServiceClient`.

## 2. Serve it

Implement the service with `GrpcServer.handlers`. Unary and client-streaming
methods return an `Effect`, server- and bidi-streaming methods a `Stream`;
requests and responses are plain domain values, and failures are
`GrpcStatusError`s:

```ts
import { NodeRuntime } from "@effect/platform-node";
import { GrpcServer, GrpcStatusError } from "@effect-grpc/effect-grpc";
import { GrpcNodeServer } from "@effect-grpc/effect-grpc/node";
import { Effect, Layer, Stream } from "effect";

import { UserService } from "./generated/demo/v1/user_service_effect_grpc.js";

const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: ({ id }) =>
    id === "missing"
      ? Effect.fail(GrpcStatusError.notFound(`No user ${id}`))
      : Effect.succeed({ user: { id, name: "Ada" } }),
  watchUsers: ({ tenantId, count }) =>
    Stream.range(1, count).pipe(
      Stream.map((sequence) => ({
        id: `${tenantId}-${sequence}`,
        name: "Ada",
        action: "updated",
        sequence,
      })),
    ),
});

const ServerLive = GrpcNodeServer.layer({
  host: "0.0.0.0",
  port: 50051,
  services: [UserServiceLive],
});

NodeRuntime.runMain(Layer.launch(ServerLive));
```

Handlers may use any Effect service. Their requirements become requirements
of the server layer, so provide them there — the services are built once and
live as long as the server:

```ts
const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: ({ id }) => Users.use((users) => users.find(id)),
  // ...
});

const ServerLive = GrpcNodeServer.layer({
  host,
  port,
  services: [UserServiceLive],
}).pipe(Layer.provide(Users.layer));
```

Each call runs in a `Scope` of its own, so a handler can acquire a resource
with `Effect.acquireRelease` and have it released when the call ends.

`GrpcNodeServer.make` is the same server as a scoped effect; it returns the
address it bound, which is what you want with `port: 0` in tests.

Each handler also receives the call's context — metadata, method identity,
signal, remaining deadline, and values set by server interceptors — as its
second argument; see [server call context and interceptors](server-context.md).

## 3. Call it

The generated client is a `Context.Service`. Its `layer` needs only a
`GrpcClient.Protocol`, which says how calls leave the process;
`GrpcNodeClient.layerProtocol` is native gRPC over HTTP/2:

```ts
import { GrpcNodeClient } from "@effect-grpc/effect-grpc/node";
import { Effect, Layer, Stream } from "effect";

import { UserServiceClient } from "./generated/demo/v1/user_service_effect_grpc.js";

const UsersLive = UserServiceClient.layer.pipe(
  Layer.provide(
    GrpcNodeClient.layerProtocol({ baseUrl: "http://localhost:50051" }),
  ),
);

const program = Effect.gen(function* () {
  const users = yield* UserServiceClient;
  const { user } = yield* users.getUser({ id: "123" });
  const events = yield* users
    .watchUsers({ tenantId: "demo", count: 3 })
    .pipe(Stream.runCollect);
  return { user, events };
}).pipe(Effect.provide(UsersLive));
```

One protocol layer serves every client built on it, so several generated
clients can share a connection.

Generated clients are not tied to Node: the package root has no Node
dependencies, and `GrpcClient.layerProtocolConnect({ transport })` runs them
over any connect `Transport` — gRPC-web or Connect in a browser, for example.

Every client method takes `GrpcClient.CallOptions` as its last argument:

- `timeoutMs` — the call's deadline. It bounds the whole call, streams
  included, and fails it with `deadline_exceeded`. A non-positive value means
  _no deadline_, not one that has already expired.
- `metadata` — request metadata, following the gRPC `-bin` convention: a key
  ending in `-bin` carries a `Uint8Array`, every other key a printable-ASCII
  `string`. A value that contradicts its key fails the call with
  `invalid_argument`, as do keys starting with the reserved `x-effect-grpc-`
  prefix.

Streaming requests are ordinary `Stream`s. If a request stream fails, the call
is cancelled and the caller gets its own error back.

## 4. Test it

Code that depends on a generated client is tested without a network. Each
client has a `layerTest` that takes handlers for the methods the test
exercises — the same handler shape a server uses:

```ts
const UsersTest = UserServiceClient.layerTest({
  getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
});

const result = await Effect.runPromise(program.pipe(Effect.provide(UsersTest)));
```

Methods left out fail with `unimplemented`. To run several clients against
complete implementations, provide `GrpcClient.layerProtocolInMemory` with the
`GrpcServer.handlers` values a server would serve. The in-memory protocol keeps
the call semantics of the wire (metadata validation and normalization,
deadlines, status errors, request-stream failure) but skips sockets, protobuf
encoding and server interceptors. Two consequences: the method schemas never
run, so they cannot reject a value, and a handler defect reaches the caller as
that defect where a server would answer `internal`.

## Bearer Authentication

`GrpcAuth` attaches `authorization: Bearer <token>` metadata to every outgoing
call. The token is resolved per request, so rotated tokens are always current;
a per-call `authorization` header still wins.

For a fixed token:

```ts
Layer.unwrap(
  Effect.gen(function* () {
    const interceptor = yield* GrpcAuth.bearerInterceptor;
    return GrpcNodeClient.layerProtocol({
      baseUrl,
      interceptors: [interceptor],
    });
  }),
).pipe(Layer.provide(GrpcAuth.layerStaticToken(token)));
```

For tokens minted by an auth endpoint and re-minted on a cadence, provide the
`BearerToken` service with `layerRefreshingToken`: it acquires once, holds the
token in a `Ref`, and forks a scoped daemon that re-mints it right away and
then every `interval`.
Refresh failures are logged and skipped — the previous token stays in place
until the next tick — so bake retries for transient failures into `refresh`:

```ts
GrpcAuth.layerRefreshingToken({
  acquire: login(credentials),
  refresh: (current) => renew(current).pipe(Effect.retry(transientOnly)),
  interval: "1 hour",
});
```

Token producers and consumers only share the `GrpcAuth.BearerToken` tag, so a
custom rotation strategy is just another layer that provides
`{ read: Effect<string> }`. For other cross-cutting headers,
`GrpcClient.metadataInterceptor` turns any metadata-resolving `Effect` into a
connect interceptor.

## TLS and mTLS

Both sides take first-class, PEM-encoded TLS options. The server terminates
TLS when `tls` is set; adding `clientCa` enables mTLS (client certificates are
required and verified against that CA):

```ts
GrpcNodeServer.layer({
  host: "0.0.0.0",
  port: 50051,
  tls: {
    key: fs.readFileSync("server.key"),
    cert: fs.readFileSync("server.crt"),
    clientCa: fs.readFileSync("client-ca.crt"), // omit for plain TLS
  },
  services: [...],
})
```

The client enables TLS through an `https://` base URL. `tls` refines the
handshake: `ca` sets the trust anchor for private CAs, `cert`/`key` present a
client certificate for mTLS:

```ts
GrpcNodeClient.layerProtocol({
  baseUrl: "https://api.example.com:50051",
  tls: {
    ca: fs.readFileSync("ca.crt"), // omit to use Node's trust store
    cert: fs.readFileSync("client.crt"), // mTLS only
    key: fs.readFileSync("client.key"),
  },
});
```

TLS handshake failures surface to callers as `GrpcStatusError` with code
`internal` (connect-node's mapping). `rejectUnauthorized: false` disables
server certificate verification for development against self-signed servers.

## Health Checking

`GrpcHealth` implements the standard
[gRPC Health Checking Protocol](https://github.com/grpc/grpc/blob/master/doc/health-checking.md)
(`grpc.health.v1.Health`), so load balancers, Kubernetes probes, and
`grpc_health_probe` work out of the box. `GrpcHealth.handlers` serves the
`Check` and `Watch` RPCs; `GrpcHealth.layer` provides the status map that backs
them and marks the overall server — the empty-string service name — as
`SERVING`:

```ts
GrpcNodeServer.layer({
  host: "0.0.0.0",
  port: 50051,
  services: [UserServiceLive, GrpcHealth.handlers],
}).pipe(Layer.provide(GrpcHealth.layer));
```

Applications register and flip per-service statuses through the
`GrpcHealth.GrpcHealth` service:

```ts
Effect.gen(function* () {
  const health = yield* GrpcHealth.GrpcHealth;
  yield* health.set("demo.v1.UserService", "SERVING");
  yield* health.set("", "NOT_SERVING"); // e.g. while draining on shutdown
  yield* health.clear("demo.v1.UserService"); // unregister
});
```

Semantics follow the spec: `Check` answers with the current status and fails
with `not_found` for unknown services; `Watch` immediately streams the current
status — `SERVICE_UNKNOWN` for unknown services — followed by one element per
status change (consecutive duplicates are suppressed).

To probe another server, use `GrpcHealth.HealthClient` like any generated
client:

```ts
Effect.gen(function* () {
  const health = yield* GrpcHealth.HealthClient;
  const { status } = yield* health.check({ service: "demo.v1.UserService" });
}).pipe(
  Effect.provide(GrpcHealth.HealthClient.layer),
  Effect.provide(GrpcNodeClient.layerProtocol({ baseUrl })),
);
```

## Server Reflection

`GrpcReflection` implements the standard
[gRPC Server Reflection Protocol](https://github.com/grpc/grpc/blob/master/doc/server-reflection.md)
(`grpc.reflection.v1.ServerReflection`), so `grpcurl`, `grpcui`, Postman, and
similar tools work against the server without local `.proto` files. Service
definitions already carry the full descriptors, so no extra codegen is needed —
pass `GrpcReflection.handlers` the services the server serves:

```ts
const services = [UserServiceLive, GrpcHealth.handlers];

GrpcNodeServer.layer({
  host: "0.0.0.0",
  port: 50051,
  services: [...services, GrpcReflection.handlers(services)],
}).pipe(Layer.provide(GrpcHealth.layer));
```

The reflection service describes itself (and everything else in `services`),
so listing and describing work immediately:

```sh
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext localhost:50051 describe demo.v1.UserService
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Semantics follow the spec: file queries answer with the requested descriptor
followed by its transitive imports, and unknown names produce an in-band
`NOT_FOUND` error response that echoes the original request instead of
failing the stream.

To query another server's reflection service, use
`GrpcReflection.ReflectionClient`:

```ts
Effect.gen(function* () {
  const reflection = yield* GrpcReflection.ReflectionClient;
  const responses = reflection.serverReflectionInfo(
    Stream.make({
      host: "",
      messageRequest: { case: "listServices", value: "*" },
    }),
  );
});
```

## The demo

`examples/` holds a runnable server and client for two protos:

```sh
pnpm demo:generate
pnpm demo:server
pnpm demo:client -- get-user --id 123
pnpm demo:client -- watch-users --tenant-id demo --count 3
```
