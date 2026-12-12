---
"@effect-grpc/effect-grpc": patch
"@effect-grpc/protoc-gen-effect-grpc": patch
---

Fixes from an adversarial review.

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
