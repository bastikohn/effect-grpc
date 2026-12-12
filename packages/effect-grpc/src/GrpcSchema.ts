import {
  type DescMessage,
  fromJson,
  type JsonValue,
  type MessageShape,
  toJson,
} from "@bufbuild/protobuf";
import {
  ListValueSchema,
  StructSchema,
  ValueSchema,
} from "@bufbuild/protobuf/wkt";
import { Duration as Duration_, Schema, SchemaTransformation } from "effect";

/**
 * Codecs for the `google.protobuf` well-known types, as generated code uses
 * them: the decoded side is the idiomatic Effect value, the encoded side is
 * the protobuf-es message the wire carries.
 *
 * Ordinary messages need no codec of their own — a generated
 * `Schema.Struct` already has the shape of its protobuf-es message — so this
 * module only holds the types whose two sides differ.
 */

const nanosPerSecond = 1_000_000_000n;
const nanosPerMilli = 1_000_000;

const SecondsAndNanos = Schema.Struct({
  seconds: Schema.BigInt,
  nanos: Schema.Number,
});

/** `google.protobuf.Timestamp` as a `Date`, truncated to milliseconds. */
export const Timestamp = SecondsAndNanos.pipe(
  Schema.decodeTo(
    Schema.Date,
    SchemaTransformation.transform({
      decode: ({ seconds, nanos }) =>
        new Date(Number(seconds) * 1000 + Math.trunc(nanos / nanosPerMilli)),
      encode: (date) => {
        const millis = date.getTime();
        const seconds = Math.floor(millis / 1000);
        return {
          seconds: BigInt(seconds),
          nanos: (millis - seconds * 1000) * nanosPerMilli,
        };
      },
    }),
  ),
);

/** `google.protobuf.Duration` as an Effect `Duration`, exact to the nanosecond. */
export const Duration = SecondsAndNanos.pipe(
  Schema.decodeTo(
    Schema.Duration,
    SchemaTransformation.transform({
      decode: ({ seconds, nanos }) =>
        Duration_.nanos(seconds * nanosPerSecond + BigInt(nanos)),
      encode: (duration) => {
        const nanos = Duration_.toNanosUnsafe(duration);
        return {
          seconds: nanos / nanosPerSecond,
          nanos: Number(nanos % nanosPerSecond),
        };
      },
    }),
  ),
);

/**
 * A `google/protobuf/wrappers.proto` type as its bare value. protobuf-es
 * already unwraps a wrapper in a singular field, so generated code only
 * needs these where the `{ value }` message survives: repeated fields, map
 * values, oneof members, and RPC inputs and outputs.
 */
const wrapper = <A>(value: Schema.Codec<A>) =>
  Schema.Struct({ value }).pipe(
    Schema.decodeTo(
      value,
      SchemaTransformation.transform({
        decode: (message: { readonly value: A }) => message.value,
        encode: (value: A) => ({ value }),
      }),
    ),
  );

const Unsigned = Schema.BigInt.check(Schema.isGreaterThanOrEqualToBigInt(0n));

export const DoubleValue = wrapper(Schema.Number);
export const FloatValue = wrapper(Schema.Number);
export const Int64Value = wrapper(Schema.BigInt);
export const UInt64Value = wrapper(Unsigned);
export const Int32Value = wrapper(Schema.Number);
export const UInt32Value = wrapper(Schema.Number);
export const BoolValue = wrapper(Schema.Boolean);
export const StringValue = wrapper(Schema.String);
export const BytesValue = wrapper(Schema.Uint8Array);

/** `google.protobuf.Any`, left packed: the type URL and the serialized bytes. */
export const Any = Schema.Struct({
  typeUrl: Schema.String,
  value: Schema.Uint8Array,
});

/**
 * A message without fields: `google.protobuf.Empty`, and any user message
 * that declares none. A bare `Schema.Struct({})` accepts every object and
 * hands it back untouched, which would leak the protobuf-es message — its
 * `$typeName` included — into the domain; this decodes to a plain `{}`.
 */
export const Empty = Schema.Struct({}).pipe(
  Schema.decode(
    SchemaTransformation.transform({
      decode: () => ({}),
      encode: () => ({}),
    }),
  ),
);

/** A JSON object: what protobuf-es makes of a `google.protobuf.Struct` field. */
export const JsonObject = Schema.Record(Schema.String, Schema.Json);

/**
 * A message whose decoded side is its canonical protobuf JSON form, for the
 * types that exist to carry JSON.
 */
const json = <Desc extends DescMessage, A extends Schema.Json>(
  desc: Desc,
  decoded: Schema.Codec<A>,
) =>
  Schema.declare(
    (input): input is MessageShape<Desc> =>
      typeof input === "object" && input !== null,
  ).pipe(
    Schema.decodeTo(
      decoded,
      SchemaTransformation.transform({
        // `decoded` validates what `toJson` produced, so the cast is checked.
        decode: (message) => toJson(desc, message) as unknown as A,
        encode: (value) => fromJson(desc, value as JsonValue),
      }),
    ),
  );

/**
 * `google.protobuf.Struct` as a JSON object. Only RPC inputs and outputs
 * need it: protobuf-es already represents a `Struct` *field* as a
 * {@link JsonObject}.
 */
export const Struct = json(StructSchema, JsonObject);

/** `google.protobuf.Value` as any JSON value. */
export const Value = json(ValueSchema, Schema.Json);

/** `google.protobuf.ListValue` as a JSON array. */
export const ListValue = json(ListValueSchema, Schema.Array(Schema.Json));

/**
 * `google.protobuf.FieldMask`, as the field paths it lists
 * (`user.display_name`). Not its JSON form: that renames paths to
 * lowerCamelCase and cannot represent every path a peer may send.
 */
export const FieldMask = Schema.Struct({ paths: Schema.Array(Schema.String) });
