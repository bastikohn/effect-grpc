# @effect-grpc/effect-grpc

## 1.0.0-beta.8

### Minor Changes

- e5b41aa: Add `GrpcServer.forwardDeadline(context, options?)`: the options for a call a
  handler makes downstream, bounded by what is left of the deadline of the call
  it is serving. A tighter `timeoutMs` in the options wins, an elapsed incoming
  deadline fails with `deadline_exceeded` instead of starting the call, and a
  call without a deadline leaves the options unchanged.

## 1.0.0-beta.7

### Minor Changes

- af24ee9: Name the `GrpcAuth` token layers like every other layer in the library.

  - **Breaking:** `GrpcAuth.staticTokenLayer` is now `GrpcAuth.layerStaticToken`
    and `GrpcAuth.refreshingTokenLayer` is `GrpcAuth.layerRefreshingToken`.

- de9d5f6: Make the package root portable and move the Node-only modules to their own
  entry point.

  - **Breaking:** `GrpcNodeClient` and `GrpcNodeServer` are imported from
    `@effect-grpc/effect-grpc/node`. Everything else stays on the package root,
    which no longer reaches `node:http2`, `@connectrpc/connect-node` or `Buffer`
    — so generated clients load in browsers and edge runtimes and run over any
    connect transport via `GrpcClient.layerProtocolConnect`.
  - **Breaking:** `@connectrpc/connect-node` is an optional peer dependency
    instead of a dependency. Install it next to `@connectrpc/connect`, at the
    same version, to use the `/node` entry; apps that use only the package root
    no longer install it.
  - The `@bufbuild/protobuf` peer range starts at `2.5.0`, the first version
    with the `codegenv2` entry the package has always imported.
  - Binary (`-bin`) metadata is emitted as unpadded base64, as the gRPC spec asks
    of senders; padded and unpadded values are both accepted.

- b0ef005: Make each generated `Schema` the whole wire codec. A schema's encoded side is
  now the protobuf-es message itself, so the generator no longer emits `from*` /
  `to*` converters, and the runtime no longer hops through a JSON-shaped
  intermediate on every message. Generated files shrink accordingly and stop
  importing `node:buffer`.

  - New `GrpcSchema` module with the codecs for `google.protobuf` well-known
    types (`Timestamp`, `Duration`, the `*Value` wrappers, `Any`, `Empty`,
    `Struct`, `Value`, `ListValue`, `FieldMask`). Generated code uses them; they
    are also usable in hand-written schemas.
  - **Breaking:** `google.protobuf.FieldMask` is `{ paths: ReadonlyArray<string> }`,
    the paths as sent, instead of its protobuf JSON string — which renames paths
    and has no form for some (`address_line_1`).
  - **Breaking:** 64-bit fields marked `[jstype = JS_STRING]` are `string`, as
    protobuf-es represents them.
  - **Breaking:** `google.protobuf.Any` is `{ typeUrl: string; value: Uint8Array }`
    (`value` was a base64 string).
  - **Breaking:** `Struct`, `Value` and `ListValue` fields are typed as JSON
    (`Schema.Json`) instead of `unknown`.
  - `google.protobuf.Empty` is now supported as a field, and every field-less
    message decodes to a plain `{}`.
  - Decoded `Uint8Array` fields are views into the received frame rather than
    copies.

  Regenerate your code.

- fea8be6: Rebuild the library around typed service definitions, modelled on Effect's own
  RPC-style modules. A generated file is now data only: a `Schema` per message
  (named like the message, with a type of the same name), one
  `GrpcService.make(descriptor, schemas)` per service, and one `Context.Service`
  client class. Clients, handler types, routing, reflection and the in-memory
  test protocol are all derived from the service definition, so there is no
  generated server code, no method registry and no per-method client wrapper.

  **Breaking — new public surface.** Regenerate your code and migrate:

  | Before                                                                       | After                                                                                  |
  | ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
  | `UserSchema` / `type User`                                                   | `User` (schema and type share the name)                                                |
  | `UserServiceGrpcRegistry`                                                    | `UserService` (a `GrpcService`)                                                        |
  | `UserServiceHandlers({...})` (an `Effect`)                                   | `GrpcServer.handlers(UserService, {...})` (a plain value)                              |
  | `UserServiceClientLayer` + `GrpcClientProtocol.layer({ baseUrl, registry })` | `UserServiceClient.layer` + `GrpcNodeClient.layerProtocol({ baseUrl })`                |
  | `GrpcInvoker.layerInMemory(...)`                                             | `UserServiceClient.layerTest({...})` / `GrpcClient.layerProtocolInMemory(...handlers)` |
  | `GrpcNodeServer.serve` / `serveAll`                                          | `GrpcNodeServer.layer` (with `Layer.launch`) / `GrpcNodeServer.make`                   |
  | `GrpcHealth.service`, `GrpcReflection.service(services)`                     | `GrpcHealth.handlers`, `GrpcReflection.handlers(services)`                             |
  | `HealthClientLayer`, `ReflectionClientLayer`                                 | `HealthClient.layer`, `ReflectionClient.layer`                                         |
  | `CodegenSupport.GrpcCallOptions`                                             | `GrpcClient.CallOptions`                                                               |
  | `CodegenSupport.GrpcServerContext` (`method.tag`)                            | `GrpcServer.CallContext` (`method.name`)                                               |
  | `GrpcClientProtocol.metadataInterceptor`                                     | `GrpcClient.metadataInterceptor`                                                       |
  | `GrpcClientProtocol.layerFromTransport`                                      | `GrpcClient.layerProtocolConnect`                                                      |
  | `GrpcClientProtocol.makeTransport`, `GrpcClientTlsOptions`                   | `GrpcNodeClient.makeTransport`, `GrpcNodeClient.TlsOptions`                            |
  | `GrpcClientTransportOptions`, `GrpcClientProtocolOptions`                    | `GrpcNodeClient.TransportOptions`, `GrpcNodeClient.ProtocolOptions`                    |
  | `GrpcNodeServer.ServeOptions`, `ServeAllOptions`                             | `GrpcNodeServer.Options`                                                               |
  | `GrpcNodeServer.GrpcServerTlsOptions`, `ServeAllService`                     | `GrpcNodeServer.TlsOptions`, `GrpcServer.Handlers`                                     |
  | `UserServiceClientService`, `UserServiceImplementation`                      | `UserServiceClient["Service"]`, `GrpcServer.Implementation<typeof UserService>`        |
  | `UserServiceClientError`, `GrpcReflection.ReflectionClientError`             | `GrpcStatusError.GrpcStatusError`                                                      |

  `GrpcNodeClient` and `GrpcNodeServer` are imported from
  `@effect-grpc/effect-grpc/node`; everything else from the package root.

  Other changes:

  - Removed modules: `GrpcMethodRegistry`, `CodegenSupport`, `GrpcInvoker`,
    `GrpcServerProtocol`, `GrpcClientProtocol`. New modules: `GrpcService`,
    `GrpcClient`, `GrpcServer`, `GrpcNodeClient`.
  - Method kinds are spelled as protobuf-es spells them (`server_streaming`, not
    `server-streaming`).
  - Handler requirements are provided to the server layer and built once; the
    `handlersEffect` step is gone.
  - `GrpcNodeServer.make` returns the address it bound, so `port: 0` works.
  - A method without a handler is answered by connect as `unimplemented`.
  - In-memory handlers receive the same `CallContext` as served handlers.
  - Well-known method inputs and outputs use the `GrpcSchema` codecs directly;
    the generated `Grpc$GoogleProtobuf…` aliases are gone.

### Patch Changes

- cea7e59: Fixes from an adversarial review.

  - Each call runs in a `Scope` of its own, on a server and in memory: a
    resource a handler acquires (`Effect.acquireRelease`) is released when the
    call ends instead of when the server stops. `Scope` is no longer part of a
    handler's requirements.
  - `GrpcNodeServer`: interrupting startup releases the server instead of
    failing with a `ReferenceError` and leaving the port bound; calls still
    open after `shutdownTimeoutMs` are ended, where they used to be served
    until the client left.
  - `GrpcAuth.layerRefreshingToken`: a refresh that dies (a rejected
    `Effect.promise`) is logged and retried on the next interval like a typed
    failure, instead of ending the refresh for good.
  - `GrpcServer.handlers` accepts a point-free handler that needs no services
    (`chat: Stream.map(f)`); `layerTest` rejects a method name the service does
    not have.
  - A caller-supplied `b3` metadata entry is left alone, like `traceparent`:
    neither propagation header is injected next to it.
  - Generator: `target=ts` is required, since every other target (the default
    included) emitted `any` for every type; message, enum and service names
    that are reserved words are rejected; `[jstype = JS_STRING]` fields must
    be decimal integers; `map<bool, V>` keys must be `"true"` or `"false"`;
    proto2 default values on enum fields are rejected like those on scalars.

- 20318e4: Drop the Effect v3 release line. The `0.1.x` versions are no longer
  maintained or released; `main`, on the current Effect (`effect@^4.2.1`), is
  the only line. Prereleases keep publishing to the `next` dist-tag until
  `1.0.0`.
- 07484a8: Target stable `effect@^4.2.1` (from `4.0.1`). Effect releases its whole
  package line together, so `@effect/platform-node` and `@effect/opentelemetry`
  move to `4.2.1` in lockstep, and those packages require Node >= 22.19 — the
  workspace `engines` floor is raised to match; the published packages keep
  theirs at Node >= 22. No Effect API used by this
  library changed or was deprecated in the range. The server request bridge now
  relies on 4.1.2's `Stream.fromAsyncIterable` never awaiting an iterator
  `return()` that is queued behind a pending pull, which replaces the hand-
  rolled detached-cleanup wrapper the bridge needed on earlier versions.
- 07484a8: Fix outbound trace propagation for 64-bit trace ids. The client now writes
  propagation headers with `effect/http/HttpTraceContext` instead of hand-rolling
  `traceparent`: ids that entered this process as compact B3 (16 hex chars) are
  padded to the 32 hex chars W3C receivers require — previously they were
  emitted un-padded and silently broke the downstream trace — and a compact B3
  (`b3`) header is emitted alongside `traceparent`. Caller-supplied
  `traceparent`/`b3` metadata still wins, and untraced (noop) calls still send
  no propagation headers.
- 8fad0a0: Fixes from a review of the typed-service redesign.

  - `GrpcServer.handlers` no longer reports a point-free handler
    (`chat: Stream.mapEffect(save)`) as needing no services: its requirements
    now surface as `unknown`, which no server accepts, until the handler takes
    its request explicitly.
  - `layerTest` accepts handlers with different requirements and reports their
    union.
  - In-memory handlers run with the services their layer was given, as a
    server's do, even where the caller holds its own; only the span stays the
    caller's.
  - A class instance can be used as an implementation: handlers are called on
    it.
  - `metadataInterceptor` fails a call whose resolved metadata is unsendable
    with `invalid_argument` instead of `unknown`.
  - `GrpcNodeServer` logs a server error raised after startup instead of
    letting it crash the process, and logs "stopped" once draining is done.
    `GrpcNodeServer.Options` without a type argument no longer accepts handlers
    that have requirements.
  - Generator: fields of a `google.protobuf` enum type (`NullValue`) are plain
    numbers instead of an import of a file that is never generated; the service
    descriptor is imported under the name protoc-gen-es exports it by; property
    keys that are not identifiers are quoted; proto2 `required` message and
    enum fields are rejected like `required` scalars.

- 07484a8: `layerRefreshingToken`'s daemon now repeats the refresh through
  `Schedule.spaced` instead of a manual `Effect.sleep` + `Schedule.forever`
  loop, matching Effect's own scoped daemons, and runs interruptibly so layer
  shutdown is never held by the daemon's wait. The first refresh cycle runs
  when the layer is built rather than one interval later.

## 1.0.0-beta.6

### Patch Changes

- 48b1aa6: Target stable `effect@^4.0.1` (from `4.0.0-rc.115`). The `effect` peer
  dependency is now a caret range instead of an exact prerelease pin, so
  consumers need to upgrade `effect` and `@effect/platform-node` to 4.0.1 or
  later. Effect 4.0.1 dropped the `unstable/` path segment
  (`effect/unstable/http` is now `effect/http`); consumer imports of those
  modules need the same rename.

## 1.0.0-beta.5

### Minor Changes

- 0560fee: Native server interceptors and a per-call handler context.

  `GrpcNodeServer.serve` and `serveAll` take `interceptors`, an array of
  connect `Interceptor`s installed once on the node adapter and run once per
  RPC for every routed service. `CodegenSupport.GrpcServerContext` — the second
  argument of every generated handler — now carries, next to `metadata`, the
  method identity (`method.tag`/`method.kind`), connect's live call `signal`,
  a live `remainingTimeoutMs()` read (`undefined` without a deadline, `0` once
  it has elapsed), and `getContextValue(key)` for typed values interceptors
  attach with `request.contextValues.set`. See
  [docs/users/server-context.md](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/server-context.md).

  **Compatibility.** Generated handler signatures are unchanged and handlers
  that only read `metadata` keep compiling. The new fields are required on the
  context the server delivers, so handwritten fixtures that build a
  `GrpcServerContext` literal must now supply `method`, `signal`,
  `remainingTimeoutMs` and `getContextValue`. `GrpcInvoker.layerInMemory` is
  unaffected: its handlers receive `GrpcInMemoryCall`, and it runs no server
  interceptors.

### Patch Changes

- 9e7a794: Target `effect@4.0.0-rc.115` (from rc.112). The pinned peer dependency
  moves with it, so consumers need to upgrade `effect` and
  `@effect/platform-node` together.
- 40dae60: Make `GrpcInvoker.layerInMemory` enforce call deadlines for server-streaming
  and bidirectional-streaming RPCs, bringing `timeoutMs` behavior into parity
  across all four RPC shapes. A positive `timeoutMs` now bounds the lifetime of
  the whole streamed call — measured from invocation, not from the last message
  — failing with `deadline_exceeded` and interrupting the handler (and, for
  bidi calls, the request stream) so their finalizers run. A non-positive
  `timeoutMs` still means no deadline.

## 1.0.0-beta.4

### Minor Changes

- cfec645: Breaking: `GrpcStatusError.code` can no longer be `"ok"`, and call metadata is
  carried once instead of per shape. Binary metadata is now symmetric across both
  invoker adapters and keyed off the `-bin` suffix, a non-positive `timeoutMs`
  uniformly means _no deadline_ on both, and client telemetry keeps `server.port`
  for scheme-default ports (443/80). `GrpcStatusCode.schema`, the wide schema, is
  removed — nothing decodes a status code that may be `"ok"`.
- 60b8093: Breaking: generated service handlers are a plain `Effect`, not a `Layer`.

  `GrpcServerProtocol.handlersLayer` becomes `handlersEffect`, returning
  `Effect<GrpcHandlers, never, R>` instead of `Layer<GrpcHandlers, never, R>`,
  and `GrpcNodeServer.ServeAllService.handlers` follows. Nothing ever consumed
  `GrpcHandlers` as a service, so the layer round trip only cost a build and a
  context read per service. The `GrpcHandlers` context key is gone.

  Regenerate your protos: the emitted `<Service>HandlersLayer` is now
  `<Service>Handlers`, and `GrpcHealth.HealthHandlersLayer` is
  `GrpcHealth.HealthHandlers`.

  Where you provided handler dependencies with `Layer.provide(deps)`, provide
  them to the whole server program — the `serveAll` effect — instead:

  ```ts
  Effect.scoped(GrpcNodeServer.serveAll({ ... })).pipe(Effect.provide(DbLayer));
  ```

  Do **not** provide them to the handlers effect. `Effect.provide` on a handlers
  effect builds the layer in a scope that closes as soon as that effect
  completes, which is immediately — so a scoped dependency is acquired,
  released, and only then handed to `serveAll`, and every request runs against a
  finalized resource with no error at the seam. Leaving the requirement
  unprovided lets it propagate through `serveAll`, where the server's own scope
  keeps finalizers running at shutdown.

  Also breaking: the four `GrpcUnary/ServerStreaming/ClientStreaming/
BidiStreamingMethodEntry` interfaces collapse into one kind-parameterised
  `GrpcMethodEntry<Kind, Request, Response>`; `GrpcStatusError` is a
  `Data.TaggedError` (its schema, `GrpcStatusCode.errorSchema` and
  `GrpcMetadata.schema` are gone), and `GrpcStatusError.unknown`,
  `GrpcMethodRegistry.GrpcMethodEntryBase` and `CodegenSupport.serverContext`
  are removed.

- cfec645: Breaking: generated clients and server handlers no longer run on Effect RPC.
  All four method kinds now go through the `GrpcInvoker` seam (`layerConnect` for
  the wire, `layerInMemory` for socket-free tests) and the unified
  `GrpcServerProtocol.GrpcHandlers` map. `GrpcMethodRegistry` owns tag lookup,
  merging, and the four domain/wire conversions. Regenerate your protos.

  Migration:

  - `GrpcNodeServer.ServeAllService` loses its `group` field — drop `group:` from
    every `serveAll` call site.
  - `GrpcServerProtocol.GrpcStreamingHandlers`/`streamingHandlersLayer` are
    replaced by the unified `GrpcHandlers` map.
  - `GrpcClientProtocol.GrpcStreamingClient` is removed — provide a `GrpcInvoker`
    (`layerConnect`, or `layerInMemory` for network-free tests) to run generated
    clients.
  - `GrpcClientProtocol.layer`/`layerFromTransport` no longer provide
    `RpcClient.Protocol`; migrate hand-built `RpcClient.make(...)` callers to the
    invoker.

- eb0a26b: Breaking: the public surface shrinks to what is actually load-bearing.

  - The generator drops the inert `errors`, `int64` and `methods` options; only
    `import_extension` remains (now honoured, including `ts`). Remove the other
    `opt:` entries from `buf.gen.yaml`.
  - `tracestate` is no longer propagated and `GrpcTracing` is gone; `traceparent`
    propagation and span parenting are unchanged.
  - `GrpcReflection` request/response schemas use the generated `{case, value}`
    oneof representation, `fileDescriptorProto` is `Uint8Array`, and the legacy
    `grpc.reflection.v1alpha` alias is no longer registered.
  - `GrpcHealth.make`/`layer` are nullary values, and `GrpcHealthService.statuses`
    plus `GrpcHealthOptions.initialStatuses` are removed.
  - The `@effect-grpc/codegen` package is discontinued and will not be published
    again — it was a second front-end to this generator. `buf generate` with the
    `protoc-gen-effect-grpc` plugin is the supported path; see the README for the
    `buf.yaml`/`buf.gen.yaml` recipe.

### Patch Changes

- cfec645: Fixes in the shared `Stream` <-> `AsyncIterable` bridge, now the single home for
  half-close vs. cancellation detection and outcome-preserving cleanup:
  overlapping pulls no longer duplicate messages or leak a fiber past teardown; a
  bidi call abandoned mid-pull no longer hangs connect's generator loop; and a
  streaming handler that abandons its request stream no longer stalls the server.

## 1.0.0-beta.3

### Minor Changes

- 713c9b6: Add `GrpcHealth`: the standard gRPC Health Checking Protocol
  (`grpc.health.v1.Health`), so load balancers, Kubernetes probes, and
  `grpc_health_probe` work out of the box.

  - `GrpcHealth.service` is a ready-made entry for `GrpcNodeServer.serveAll`
    that registers the `Health` service (`Check` unary, `Watch`
    server-streaming) next to the application services.
  - `GrpcHealth.layer()` provides the backing per-service status map. It marks
    the overall server (the empty-string service name) as `SERVING` by default;
    `initialStatuses` overrides that. Applications flip statuses through the
    `GrpcHealth.GrpcHealth` service: `set`, `clear`, `check`, `watch`, and a
    `statuses` snapshot.
  - Semantics follow the spec: `Check` returns the current status and fails
    with `not_found` for unknown services; `Watch` immediately streams the
    current status — `SERVICE_UNKNOWN` for unknown services — followed by one
    element per status change (consecutive duplicates are suppressed).
  - `GrpcHealth.HealthClient`/`HealthClientLayer` provide a client for probing
    remote servers, shaped like generated clients; `HealthGrpcRegistry` plugs
    into `GrpcClientProtocol.layer`.

- 976a7fa: Add `GrpcReflection`: the standard gRPC Server Reflection Protocol
  (`grpc.reflection.v1.ServerReflection`, plus the legacy `v1alpha` alias), so
  `grpcurl`, `grpcui`, Postman, and similar tools work against the server
  without local `.proto` files.

  - `GrpcReflection.service(services)` is a ready-made entry for
    `GrpcNodeServer.serveAll`; pass it the same services array you pass to
    `serveAll`. It answers reflection queries from the descriptors the
    generated registries already carry, so no extra codegen or runtime `.proto`
    loading is involved, and it describes itself and the health service too.
  - Semantics follow the spec: `list_services`, `file_by_filename`,
    `file_containing_symbol`, `file_containing_extension`, and
    `all_extension_numbers_of_type` are all implemented; file answers include
    the requested descriptor followed by its transitive imports; unknown names
    produce an in-band `NOT_FOUND` error response that echoes the original
    request instead of failing the stream.
  - The same handler serves both the `v1` and `v1alpha` service names — older
    tools that only probe `v1alpha` work unchanged.
  - `GrpcReflection.ReflectionClient`/`ReflectionClientLayer` provide a client
    for querying remote reflection services, shaped like generated clients;
    `ReflectionGrpcRegistry` plugs into `GrpcClientProtocol.layer`.
  - `GrpcReflection.makeIndex`/`respond` expose the pure lookup layer for
    advanced composition and testing.

- 904056d: OpenTelemetry-aligned tracing and metrics for clients and servers.

  - Span attributes keep following the current OTel RPC semantic conventions:
    `rpc.system.name` (`"grpc"`), the fully qualified `rpc.method`
    (`demo.v1.UserService/GetUser`), and the string `rpc.response.status_code`
    (`"OK"`, `"NOT_FOUND"`, ...), with `error.type` (same status name) when
    the call is an error.
  - Error classification is asymmetric per semconv: client spans/metrics treat
    every non-`OK` status as an error; server spans/metrics only the
    server-fault codes (`UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`,
    `INTERNAL`, `UNAVAILABLE`, `DATA_LOSS`). Other server outcomes record
    their status but close the span cleanly, so client-caused conditions
    (`NOT_FOUND`, `CANCELLED`, ...) do not pollute server error rates.
  - New zero-config RPC metrics via Effect `Metric`:
    `rpc.client.call.duration` and `rpc.server.call.duration` histograms
    (unit `s`, OTel-recommended boundaries), recorded for all four method
    kinds — including failure and cancellation paths — and tagged with
    `rpc.system.name`, `rpc.method`, `rpc.response.status_code`, `error.type`
    per the classification above, plus `server.address`/`server.port` on the
    client (`server.port` is a string on metrics — Effect metric attributes
    are string-only — deviating from the semconv's integer type). Exporting
    stays the app's concern (any Effect Tracer/Metric exporter works).
  - Client bidi streams that the consumer closes early (e.g. `Stream.take`)
    now record `CANCELLED` instead of `OK`.
  - Client spans end in an error state for every non-`OK` outcome, including
    cancellation via fiber interruption or an early stream close — previously
    those closed with interrupt/success exits that exporters map to OTel `OK`,
    contradicting the recorded `CANCELLED` attributes.
  - `tracestate` pass-through for all four method kinds: servers rehydrate an
    incoming `tracestate` header into the handler's context under the new
    exported `GrpcTracing.TraceState` reference (and attach it to the
    `ExternalSpan` parent's annotations); clients resolve the outgoing header
    from caller metadata first, then span-ancestry annotations, then the
    ambient reference, alongside the injected `traceparent`. Per W3C trace
    context, a `tracestate` arriving without a valid W3C `traceparent` (e.g.
    on a B3-only request) is discarded.

  See the new [observability guide](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/observability.md)
  for the full list of span/metric names and attributes and how to hook up an
  OTLP exporter.

## 1.0.0-beta.2

### Patch Changes

- 28be2ee: Improve npm package metadata and READMEs: add `keywords`, `homepage`, and
  `author` to all published packages, and rewrite the per-package READMEs to be
  standalone (install instructions, quickstart, absolute documentation links) so
  they render usefully on npmjs.com.

## 1.0.0-beta.1

### Minor Changes

- c41387f: Add first-class TLS/mTLS support to the server and client.

  `GrpcNodeServer.serve`/`serveAll` accept a `tls` option (`key`, `cert`, both
  PEM) and terminate TLS via `http2.createSecureServer`. Setting `clientCa`
  enables mutual TLS: the handshake requires a client certificate signed by that
  CA and rejects connections without one.

  `GrpcClientProtocol.layer`/`makeTransport` accept a `tls` option that merges
  into connect-node's `nodeOptions`: `ca` sets the trust anchor for private CAs,
  `cert`/`key` present a client certificate for mTLS, and
  `rejectUnauthorized: false` disables server verification for development.
  `tls` requires an `https://` `baseUrl` and `cert`/`key` must be passed
  together — violations fail fast with a clear error. The raw `nodeOptions`
  escape hatch keeps working; `tls` wins for the keys it sets.

  TLS handshake failures surface to callers as `GrpcStatusError` with code
  `internal`, following connect-node's error mapping.

- 9768a86: Add `GrpcAuth`: first-class bearer-token authentication for clients.

  - `BearerToken` service tag decouples token producers from consumers: any
    layer that provides `{ read: Effect<string> }` can back the interceptor.
  - `bearerInterceptor` (and `bearerInterceptorFrom` for arbitrary token
    sources) attaches `authorization: Bearer <token>` to every outgoing call,
    re-reading the token per request so rotations apply immediately. Built on
    `metadataInterceptor`, so a per-call `authorization` header wins.
  - `staticTokenLayer` provides a fixed token.
  - `refreshingTokenLayer` acquires a token once, holds it in a `Ref`, and forks
    a scoped daemon that re-mints it on an interval. Refresh failures are logged
    and skipped (the previous token stays until the next tick); bake retries for
    transient failures into the `refresh` effect.

## 1.0.0-beta.0

### Major Changes

- 8a1c3aa: Target stable Effect v4 for the 1.0 line.

### Minor Changes

- 0440966: Add client-streaming and bidi-streaming support via a direct streaming bridge.

  The Effect RPC wire protocol has no client-to-server stream, so the two new
  method kinds bypass `RpcClient`/`RpcServer` and bridge `Stream` <->
  `AsyncIterable` directly over the same connect transport and registry. Unary
  and server-streaming methods are unchanged.

  Generated clients gain per-kind signatures — client-streaming
  `(requests: Stream<I, E>, options?) => Effect<O, ClientError | E>` and bidi
  `(requests: Stream<I, E>, options?) => Stream<O, ClientError | E>` — served by
  the new `GrpcClientProtocol.GrpcStreamingClient`, which
  `layer`/`layerFromTransport` now provide alongside `RpcClient.Protocol`.
  Generated implementations extend symmetrically with
  `(requests: Stream<I, GrpcStatusError>, context)` handlers; the generated
  `*HandlersLayer` publishes them through the new
  `GrpcServerProtocol.GrpcStreamingHandlers` context key, so `serveAll` wiring is
  unchanged for users.

  Semantics: interrupting the returned `Effect`/`Stream` cancels the call; if the
  request stream fails, the call is cancelled and the caller sees the original
  error while the server observes `cancelled`; request-stream completion
  half-closes the call; streamed messages are decoded/encoded per message with
  the generated schemas. Effect RPC middleware does not apply to the direct
  streaming path.

  Breaking: `GrpcMethodEntry` gains a required `successSchema` (regenerate your
  protos), and the codegen option `ignore_unsupported_methods` is removed — all
  four gRPC method kinds are now supported and `methods` defaults to all of them.

- ffc6e83: Invert client transport construction and add an Effect-native metadata interceptor.

  `GrpcClientProtocol.layer` now accepts the full connect-node `GrpcTransportOptions`
  (re-exported from the package) alongside `registry`, so TLS (`nodeOptions`),
  `interceptors`, compression, and `defaultTimeoutMs` are all configurable without
  depending on `@connectrpc/connect-node` directly. The transport is built through
  the new `makeTransport`, and `layerFromTransport` builds the protocol from an
  existing `Transport` — to share one transport across services, or inject a fake
  in tests. Span `server.address`/`server.port` now derive from `baseUrl` and can
  be overridden with the new `serverAddress` option.

  Add `GrpcClientProtocol.metadataInterceptor(resolve)`, which adapts an
  `Effect<GrpcMetadata, never, R>` into a connect `Interceptor`. It resolves once
  per request against the context captured when the interceptor is built — so a
  token rotated in a `Ref`/service stays current — and attaches headers as
  defaults: a header already present on the call (per-call `GrpcCallOptions.metadata`
  or the injected `traceparent`) is left untouched. Pass it via `interceptors`.

  Breaking: `GrpcClientProtocolOptions.baseUrl` is now a `string` (was `URL`); pass
  `url.toString().replace(/\/$/, "")` where you previously passed a `URL`.

- 94b398b: Make `GrpcStatusError` a schema-backed `Schema.TaggedErrorClass` and use the
  class itself as the generated RPC error schema. The parallel `schema` struct,
  the duck-typed `isGrpcStatusError`, and `fromEncoded` are removed. Generated
  clients now decode failures into real `GrpcStatusError` instances, discriminated
  by their `_tag` (e.g. `Effect.catchTag("GrpcStatusError", …)`), and the
  `<Service>ClientError` alias collapses to `GrpcStatusError | RpcClientError`.

  Breaking: remove uses of `GrpcStatusError.schema`, `GrpcStatusError.fromEncoded`,
  and `GrpcStatusError.isGrpcStatusError`; discriminate failures by
  `_tag === "GrpcStatusError"` (or `Effect.catchTag`) instead.
