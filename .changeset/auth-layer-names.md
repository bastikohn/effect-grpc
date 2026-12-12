---
"@effect-grpc/effect-grpc": minor
---

Name the `GrpcAuth` token layers like every other layer in the library.

- **Breaking:** `GrpcAuth.staticTokenLayer` is now `GrpcAuth.layerStaticToken`
  and `GrpcAuth.refreshingTokenLayer` is `GrpcAuth.layerRefreshingToken`.
