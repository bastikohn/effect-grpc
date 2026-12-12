---
"@effect-grpc/effect-grpc": minor
"@effect-grpc/protoc-gen-effect-grpc": minor
---

Make each generated `Schema` the whole wire codec. A schema's encoded side is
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
