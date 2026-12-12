---
"@effect-grpc/effect-grpc": patch
"@effect-grpc/protoc-gen-effect-grpc": patch
---

Fixes from a review of the typed-service redesign.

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
