---
"@effect-grpc/effect-grpc": minor
---

Make the package root portable and move the Node-only modules to their own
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
