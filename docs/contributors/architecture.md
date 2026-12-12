# Architecture

The repository has two public packages:

- `@effect-grpc/effect-grpc` — the runtime: service definitions, the client
  and server built from them, the Node transport, status and metadata types,
  and the well-known-type codecs.
- `@effect-grpc/protoc-gen-effect-grpc` — the build-time plugin that turns
  protobuf descriptors into Effect schemas, service definitions and client
  classes.

## One data model

Everything hangs off `GrpcService`: a protobuf-es service descriptor paired
with an Effect `Schema` for each method's input and output
(`GrpcService.make`). Call kinds, wire paths and routing come from the
descriptor; domain types and codecs come from the schemas. A schema's encoded
side _is_ the protobuf-es message, so one schema pass is the whole conversion
between wire and domain values (`internal/codec.ts`), with one error policy: a
request the codec rejects is `invalid_argument`, a response it rejects is
`internal`.

Generated code is therefore data, not behaviour: schemas, one
`GrpcService.make(...)` per service, and one `Context.Service` client class
whose `layer` is `GrpcClient.make(service)`. There is no generated server
code. `GrpcHealth` and `GrpcReflection` are hand-written in exactly the
generated shape.

## Modules

| Module                                              | Owns                                                                                                |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `GrpcService`                                       | The service definition and its `Method`s.                                                           |
| `GrpcClient`                                        | The typed `Client`, the `Protocol` service calls go through, the connect and in-memory protocols.   |
| `GrpcServer`                                        | `handlers` (a service plus its implementation), the per-call `CallContext`, and the connect routes. |
| `GrpcNodeClient` / `GrpcNodeServer`                 | Node's HTTP/2 transport and listener, TLS.                                                          |
| `GrpcSchema`                                        | Codecs for `google.protobuf` well-known types.                                                      |
| `GrpcStatusError`, `GrpcStatusCode`, `GrpcMetadata` | The error and metadata model shared by both sides.                                                  |
| `GrpcAuth`, `GrpcHealth`, `GrpcReflection`          | Batteries built on the modules above.                                                               |

`GrpcClient.Protocol` is the single client-side seam: four functions, one per
call shape, each taking a `Method`. A protocol owns codecs, deadlines, status
mapping and telemetry. `GrpcServer.Handlers` is the single server-side seam: a
plain `{ service, implementation }` value. The node server and the in-memory
protocol both run those same handlers, so there is one handler model.

Server-side cross-cutting behaviour is connect's: `GrpcNodeServer` forwards
native `Interceptor`s to the connect node adapter, once, and nowhere else.
There is no second interceptor dispatcher and no Effect middleware pipeline.

The runtime has two entry points. The package root is portable: it runs
wherever connect does, browsers and edge runtimes included, and a lint rule
keeps `node:` imports and the `GrpcNode*` modules out of it. `@effect-grpc/effect-grpc/node` adds the
`GrpcNode*` modules. Generated code imports only the root. Files under
`internal/*` are not public and package exports intentionally block those
subpaths.

## Codegen

`protoc-gen-effect-grpc` builds a small model from protobuf descriptors and
then prints deterministic TypeScript. The model is intentionally narrower than
protobuf itself. Unsupported protobuf constructs must fail before code is
emitted — do not map a field to a broader schema just to make generation
succeed. Each newly supported protobuf feature needs a descriptor/plugin
fixture test, generated snapshot coverage, round-trip coverage through real
protobuf-es messages, and E2E coverage when the feature affects transport
behavior.

## Testing

Use the demo E2E suites as the reference vertical slice for native gRPC
behavior across all four method kinds. They cover success, status failures,
metadata, trace headers, deadlines, mid-stream failures, request-stream
failures, cancellation in both directions, TLS, and server interceptors.

Runtime tests cover the library's own semantics, over a loopback server where
the wire matters: the codec error policy per call shape, handler interruption when a call is aborted, the
per-call handler context, telemetry, and parity between the connect and
in-memory protocols — including the public deadline contract, that a positive
`timeoutMs` bounds the lifetime of every call shape with `deadline_exceeded`.
The in-memory protocol stays at the domain level on purpose: it does not
emulate HTTP/2, wire framing, `grpc-timeout` headers, or server interceptors.

Generator tests should use descriptor/plugin fixtures for every unsupported
protobuf construct so codegen fails clearly instead of emitting incorrect
schemas.

Package smoke must exercise packed packages, root exports, blocked internal
subpaths, package JSON imports, the plugin binary, real Buf generation, and
typechecking of generated output in a temporary consumer.
