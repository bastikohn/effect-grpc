---
"@effect-grpc/effect-grpc": minor
---

Name the `GrpcAuth` token layers like every other layer in the library.

- **Breaking:** `GrpcAuth.staticTokenLayer` is now `GrpcAuth.layerStaticToken`
  and `GrpcAuth.refreshingTokenLayer` is `GrpcAuth.layerRefreshingToken`.

Internally, client telemetry now derives a call's status from how the call
ended instead of recording it at every step, and the server's connect bridging
moved out of `GrpcServer` into an internal module. Neither changes behaviour.
