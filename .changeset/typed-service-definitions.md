---
"@effect-grpc/effect-grpc": minor
"@effect-grpc/protoc-gen-effect-grpc": minor
---

Rebuild the library around typed service definitions, modelled on Effect's own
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
