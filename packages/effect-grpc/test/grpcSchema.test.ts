import {
  create,
  type DescMessage,
  fromBinary,
  toBinary,
} from "@bufbuild/protobuf";
import {
  AnySchema,
  BytesValueSchema,
  DurationSchema,
  EmptySchema,
  FieldMaskSchema,
  Int64ValueSchema,
  ListValueSchema,
  StringValueSchema,
  StructSchema,
  TimestampSchema,
  UInt64ValueSchema,
  ValueSchema,
} from "@bufbuild/protobuf/wkt";
import { Duration, Schema } from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcSchema from "../src/GrpcSchema.js";

/**
 * Domain value -> message init -> real protobuf-es message -> bytes -> message
 * -> domain value: the same path a value takes across a call.
 */
const overTheWire = (
  codec: Schema.Codec<unknown, unknown>,
  desc: DescMessage,
  value: unknown,
): unknown => {
  const message = create(desc, Schema.encodeUnknownSync(codec)(value) as never);
  return Schema.decodeUnknownSync(codec)(
    fromBinary(desc, toBinary(desc, message)),
  );
};

describe("well-known codecs", () => {
  it.each([
    [
      "Timestamp",
      GrpcSchema.Timestamp,
      TimestampSchema,
      new Date("2026-01-02T03:04:05.678Z"),
    ],
    [
      "Timestamp before the epoch",
      GrpcSchema.Timestamp,
      TimestampSchema,
      new Date(-1500),
    ],
    [
      "Duration",
      GrpcSchema.Duration,
      DurationSchema,
      Duration.nanos(1_500_000_001n),
    ],
    ["StringValue", GrpcSchema.StringValue, StringValueSchema, "wrapped"],
    ["Int64Value", GrpcSchema.Int64Value, Int64ValueSchema, -(2n ** 62n)],
    ["UInt64Value", GrpcSchema.UInt64Value, UInt64ValueSchema, 2n ** 63n],
    [
      "BytesValue",
      GrpcSchema.BytesValue,
      BytesValueSchema,
      new Uint8Array([0, 255]),
    ],
    [
      "Any",
      GrpcSchema.Any,
      AnySchema,
      { typeUrl: "type.test/Thing", value: new Uint8Array([1, 2, 3]) },
    ],
    ["Empty", GrpcSchema.Empty, EmptySchema, {}],
    [
      "Struct",
      GrpcSchema.Struct,
      StructSchema,
      { name: "n", nested: { list: [1, "two", null, true] } },
    ],
    ["Value", GrpcSchema.Value, ValueSchema, ["any", { json: 1 }]],
    ["ListValue", GrpcSchema.ListValue, ListValueSchema, [1, { a: null }]],
    [
      "FieldMask",
      GrpcSchema.FieldMask,
      FieldMaskSchema,
      // `address_line_1` has no protobuf JSON form.
      { paths: ["user_name", "home.address_line_1"] },
    ],
  ] as ReadonlyArray<
    readonly [string, Schema.Codec<unknown, unknown>, DescMessage, unknown]
  >)("round trips %s over the wire", (_name, codec, desc, value) => {
    expect(overTheWire(codec, desc, value)).toEqual(value);
  });

  it("truncates a Timestamp to the millisecond a Date can hold", () => {
    const message = create(TimestampSchema, { seconds: 1n, nanos: 2_999_999 });

    expect(Schema.decodeUnknownSync(GrpcSchema.Timestamp)(message)).toEqual(
      new Date(1002),
    );
  });

  it.each([
    ["an invalid Date", GrpcSchema.Timestamp, new Date(Number.NaN)],
    ["an infinite Duration", GrpcSchema.Duration, Duration.infinity],
    ["a negative unsigned value", GrpcSchema.UInt64Value, -1n],
    ["a non-JSON Struct", GrpcSchema.Struct, { when: new Date(0) }],
  ] as ReadonlyArray<
    readonly [string, Schema.Codec<unknown, unknown>, unknown]
  >)("refuses to encode %s", (_name, codec, value) => {
    expect(() => Schema.encodeUnknownSync(codec)(value)).toThrow();
  });
});
