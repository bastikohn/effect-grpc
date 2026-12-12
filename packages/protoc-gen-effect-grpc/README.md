# @effect-grpc/protoc-gen-effect-grpc

[![npm version](https://img.shields.io/npm/v/@effect-grpc/protoc-gen-effect-grpc.svg)](https://www.npmjs.com/package/@effect-grpc/protoc-gen-effect-grpc)
[![license](https://img.shields.io/npm/l/@effect-grpc/protoc-gen-effect-grpc.svg)](https://github.com/bastikohn/effect-grpc/blob/main/LICENSE)

Build-time protobuf generator for
[`effect-grpc`](https://github.com/bastikohn/effect-grpc). It emits one
`*_effect_grpc.ts` file beside protobuf-es output, holding for the runtime
package [`@effect-grpc/effect-grpc`](https://www.npmjs.com/package/@effect-grpc/effect-grpc):

- one [Effect](https://effect.website) `Schema` per message and enum, named
  like it and sharing its name with its type (messages are opaque structs, so
  signatures and hovers read `GetUserRequest`, while plain object literals
  still fit);
- one `GrpcService.make(...)` definition per service, pairing the protobuf-es
  descriptor with those schemas;
- one client per service (`<Service>Client`), a `Context.Service` with
  `layer` and `layerTest`.

```ts
export class GetUserRequest extends Schema.Opaque<GetUserRequest>()(
  Schema.Struct({
    id: Schema.String,
  }),
) {}

export const UserService = GrpcService.make(UserServicePb, {
  getUser: { input: GetUserRequest, output: GetUserResponse },
  watchUsers: { input: WatchUsersRequest, output: UserEvent },
});

export class UserServiceClient extends Context.Service<
  UserServiceClient,
  GrpcClient.Client<typeof UserService>
>()("demo.v1.UserService/Client") {
  static readonly layer = Layer.effect(
    UserServiceClient,
    GrpcClient.make(UserService),
  );
  static readonly layerTest = GrpcClient.layerTest(
    UserServiceClient,
    UserService,
  );
}
```

No server code is generated: implement a service with
`GrpcServer.handlers(UserService, { ... })`. All four gRPC method kinds are
supported; the call kind of each method comes from the descriptor.

## Install

```sh
pnpm add -D @bufbuild/buf @bufbuild/protoc-gen-es @effect-grpc/protoc-gen-effect-grpc@next
```

Requires Node.js >= 22.

## Usage with Buf

Configure both plugins in a `buf.gen.yaml`. `protoc-gen-es` emits the
protobuf-es messages and `protoc-gen-effect-grpc` emits the effect-grpc glue:

```yaml
version: v2
clean: true
plugins:
  - local: protoc-gen-es
    out: src/generated
    opt:
      - target=ts
      - import_extension=js
  - local: protoc-gen-effect-grpc
    out: src/generated
    opt:
      - target=ts
      - import_extension=js
```

Buf resolves the `local:` plugins from `node_modules`, so no global install is
required:

```sh
pnpm exec buf generate
```

## Options

Pass these under `opt:` in `buf.gen.yaml` (or as `--effect-grpc_opt` flags when
invoking `protoc` directly):

| Option             | Values             | Default  | Description                               |
| ------------------ | ------------------ | -------- | ----------------------------------------- |
| `target`           | `ts`               | `js+dts` | Required: pass `target=ts`.               |
| `import_extension` | `none`, `js`, `ts` | `none`   | Extension used in generated import paths. |

Any other `target`, including the default, fails codegen: protoplugin would
transpile the generated code on its own, where its imports cannot be
resolved, and every generated type would silently become `any`. Compile the
generated TypeScript with your project instead.

`import_extension` follows the standard protoplugin option, matching
`protoc-gen-es`: the default emits extensionless relative imports. Node ESM
consumers should pass `import_extension=js` (as the recipe above does) so
generated imports resolve at runtime.

Unknown options and unsupported values fail codegen with a clear error.

## Supported protobuf shapes

Scalar fields (including `optional` and 64-bit-as-`bigint`), messages
(including nested and cross-package imported), enums, repeated, map, and oneof
fields, plus the common protobuf well-known types used by service APIs:
timestamps, durations, wrapper values, `Any`, `Struct`, `Value`, `ListValue`,
and `FieldMask`. Codegen fails fast for import cycles, unsupported well-known
types, proto2 required/default behavior, and message, enum or service names
that are reserved words — see
[current limitations](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/limitations.md).

## Documentation

- [Getting started](https://github.com/bastikohn/effect-grpc/blob/main/docs/users/getting-started.md)
- [Repository](https://github.com/bastikohn/effect-grpc)

## License

[Apache-2.0](https://github.com/bastikohn/effect-grpc/blob/main/LICENSE)
