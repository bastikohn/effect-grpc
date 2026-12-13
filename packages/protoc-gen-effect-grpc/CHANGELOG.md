# @effect-grpc/protoc-gen-effect-grpc

## 1.0.0-beta.8

## 1.0.0-beta.7

### Minor Changes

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

## 1.0.0-beta.6

## 1.0.0-beta.5

### Minor Changes

- 5a3819d: Breaking: the generator emits through protoplugin's `GeneratedFile`, so import
  statements are derived from what is actually printed instead of a
  hand-maintained prediction. Regenerate your protos. Three visible changes:

  - `import_extension` now follows protoplugin's standard parsed option and its
    default of `none` (extensionless relative imports), matching
    `protoc-gen-es`; the plugin no longer forces `.js`. Node ESM consumers
    should pass `import_extension=js` in `buf.gen.yaml` — every documented
    recipe already does.
  - Generated file headers change format: protoplugin's standard preamble
    (plugin name and version, the sanitized parameter string, and the source
    proto file) replaces the previous one-line `DO NOT EDIT` header. The
    version in the header is read from the plugin's own `package.json`, so it
    always matches the installed release — expect the header line to change
    when you regenerate after upgrading.
  - Import statements collapse to one line per source, type-only imports split
    into `import type` statements, and imported names that collide with a local
    declaration are aliased (`User$1`). The aliasing fixes a real bug: importing
    a same-named message from another proto package previously emitted a file
    that failed to compile with duplicate identifiers. Well-known JSON schema
    references now use their plain `@bufbuild/protobuf/wkt` export names
    (`StructSchema` instead of a local `ProtobufStructSchema` alias) and JSON
    conversions call `toJson`/`fromJson`.

## 1.0.0-beta.4

### Minor Changes

- cfec645: Generated files compile cleanly under `noUnusedLocals`/`noUnusedParameters` and
  can no longer be shadowed by legal proto names: base64, oneof, well-known, and
  `Empty` converters moved into a `Grpc$` namespace, unused bare `type` aliases
  and helper emissions are dropped, and file usage is derived once in a single
  analysis the renderers consume. Regenerate to pick up the renamed converters.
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

- 4ace7a5: Take the identity of a well-known method input/output from the protobuf
  descriptor instead of the name the generator printed for it. A message merely
  _named_ `GrpcGoogleProtobufTimestamp` was read back as `google.protobuf.Timestamp`
  whenever it appeared as a method input or output: the file declared
  `GrpcGoogleProtobufTimestampSchema` and its type twice and did not compile
  (TS2451/TS2300). The same lookup routed a `GrpcGoogleProtobufBoolValue` message
  through the wrapper's `{ value }` boxing converter and a `GrpcGoogleProtobufEmpty`
  message through the Empty converter, which dropped every field — the wrong
  converter, alongside the duplicate-declaration error. Method types now carry
  their descriptor's well-known kind through the model, so no naming decision can
  be mistaken for an identity one.

  **Generated well-known method types move into the `Grpc$` namespace.** The
  converters were namespaced already; their schema and type now join them, so
  `GrpcGoogleProtobufTimestamp` becomes `Grpc$GoogleProtobufTimestamp` (likewise
  `Duration`, the `*Value` wrappers, and `Empty`). `$` is legal in TypeScript
  identifiers but never in protobuf ones, so the generator's names are now
  unreachable from a `.proto` by construction, and a message of your own can share
  a file with the well-known it is named after. Regenerate, and rename any handler
  or client signature that spells one of these types.

## 1.0.0-beta.3

## 1.0.0-beta.2

### Patch Changes

- 28be2ee: Improve npm package metadata and READMEs: add `keywords`, `homepage`, and
  `author` to all published packages, and rewrite the per-package READMEs to be
  standalone (install instructions, quickstart, absolute documentation links) so
  they render usefully on npmjs.com.

## 1.0.0-beta.1

### Patch Changes

- 3afea71: Fix generated converters for messages with no fields. Empty messages now emit
  `_message`/`_value` parameters and omit the dead `const message = value as …`
  local, matching the well-known `Empty` handling. Previously the non-underscore
  forms were always emitted, tripping `noUnusedParameters`/`noUnusedLocals` in
  consumers with stricter tsconfigs.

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

- 94b398b: Make `GrpcStatusError` a schema-backed `Schema.TaggedErrorClass` and use the
  class itself as the generated RPC error schema. The parallel `schema` struct,
  the duck-typed `isGrpcStatusError`, and `fromEncoded` are removed. Generated
  clients now decode failures into real `GrpcStatusError` instances, discriminated
  by their `_tag` (e.g. `Effect.catchTag("GrpcStatusError", …)`), and the
  `<Service>ClientError` alias collapses to `GrpcStatusError | RpcClientError`.

  Breaking: remove uses of `GrpcStatusError.schema`, `GrpcStatusError.fromEncoded`,
  and `GrpcStatusError.isGrpcStatusError`; discriminate failures by
  `_tag === "GrpcStatusError"` (or `Effect.catchTag`) instead.

- 94b398b: Expand the supported proto matrix: nested messages and nested enums
  (generated with protobuf-es-style `Outer_Inner` names), cross-package
  imported messages (including in repeated, map, oneof, and method
  input/output positions), imported and repeated enum fields, `optional`
  scalar and enum fields with presence preserved as `undefined`, and
  64-bit integers as `bigint` by default (`int64=bigint` is now the
  default and remains accepted as an explicit option).
