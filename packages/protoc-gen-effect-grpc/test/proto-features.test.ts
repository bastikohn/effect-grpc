import { pathToFileURL } from "node:url";

import {
  create,
  type DescMessage,
  fromBinary,
  toBinary,
} from "@bufbuild/protobuf";
import {
  AnySchema,
  BoolValueSchema,
  DurationSchema,
  EmptySchema,
  StructSchema,
  TimestampSchema,
} from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";

import {
  generateProtoFeature,
  type GeneratedProtoFeature,
  runTypecheck,
  writeTypecheckSource,
} from "./protoFeatureFixtures.js";
import {
  Duration,
  Schema,
} from "../../effect-grpc/node_modules/effect/dist/index.js";

interface SchemaEntry {
  readonly payloadSchema: Schema.Codec<unknown, unknown>;
}

/**
 * A generated method's request schema, exercised against real protobuf-es
 * messages: `encode` hands the encoded side to `create()` like the runtime
 * does, `decode` reads a message, and `roundTrip` goes through the binary
 * wire format in between.
 */
const methodCodec = async (
  feature: GeneratedProtoFeature,
  registryName: string,
  method: string,
  type: DescMessage | string,
) => {
  const generated = await import(pathToFileURL(feature.effectFile).href);
  const pb = await import(
    pathToFileURL(feature.effectFile.replace(/_effect_grpc\.ts$/, "_pb.ts"))
      .href
  );
  const registry = generated[registryName] as Map<string, SchemaEntry>;
  const entry = [...registry.entries()].find(([tag]) =>
    tag.endsWith(`/${method}`),
  )?.[1];
  if (!entry) throw new Error(`missing registry entry: ${method}`);
  const desc: DescMessage =
    typeof type === "string" ? pb[`${type}Schema`] : type;

  const encode = (value: unknown) =>
    create(desc, Schema.encodeUnknownSync(entry.payloadSchema)(value) as never);
  const decode = (message: unknown) =>
    Schema.decodeUnknownSync(entry.payloadSchema)(message);
  const roundTrip = (value: unknown) =>
    decode(fromBinary(desc, toBinary(desc, encode(value))));
  const message = (init: object = {}) => create(desc, init as never);
  return { encode, decode, roundTrip, message, generated, pb };
};

const expectSnapshot = (
  name: string,
  options?: Parameters<typeof generateProtoFeature>[1],
) => {
  const feature = generateProtoFeature(name, options);
  expect([...feature.files.entries()]).toMatchSnapshot();
};

const importedMessages = {
  primary: "imported_messages.proto",
  protoFiles: ["imported_common.proto", "imported_messages.proto"],
};
const crossPackage = {
  primary: "cross_package.proto",
  protoFiles: ["cross_package_common.proto", "cross_package.proto"],
};
const sameName = {
  primary: "same_name.proto",
  protoFiles: ["same_name_common.proto", "same_name.proto"],
};

/** A typecheck source line proving a domain value fits a generated schema. */
const encodes = (schema: string, value: string) =>
  `Schema.encodeSync(${schema})(${value});`;

describe("proto feature fixtures", () => {
  it("snapshots generated output", () => {
    expectSnapshot("repeated_scalars");
    expectSnapshot("repeated_messages");
    expectSnapshot("enums");
    expectSnapshot("imported_messages", importedMessages);
    expectSnapshot("int64_bigint");
    expectSnapshot("well_known_types");
    expectSnapshot("field_shapes");
    expectSnapshot("maps");
    expectSnapshot("oneofs");
    expectSnapshot("nested_messages");
    expectSnapshot("cross_package", crossPackage);
    expectSnapshot("optional_scalars");
    expectSnapshot("empty_messages");
    expectSnapshot("bytes_collision");
    expectSnapshot("same_name", sameName);
  }, 120_000);

  it("typechecks generated output", () => {
    const stage = (
      feature: GeneratedProtoFeature,
      lines: ReadonlyArray<string>,
    ) =>
      writeTypecheckSource(
        feature,
        ['import { Schema } from "effect";', ...lines, ""].join("\n"),
      );

    stage(generateProtoFeature("repeated_scalars"), [
      'import { RepeatedScalarsSchema, type RepeatedScalars } from "./repeated_scalars_effect_grpc.js";',
      "const value: RepeatedScalars = {",
      '  tags: ["alpha"],',
      "  flags: [true],",
      "  blobs: [new Uint8Array([1, 2])],",
      "  scores: [1],",
      "  counts: [2],",
      "  ratios: [1.5],",
      "  weights: [2.5],",
      "};",
      encodes("RepeatedScalarsSchema", "value"),
    ]);
    stage(generateProtoFeature("repeated_messages"), [
      'import { UserListSchema, type UserList } from "./repeated_messages_effect_grpc.js";',
      'const value: UserList = { users: [{ id: "1", addresses: [{ city: "Berlin" }] }] };',
      encodes("UserListSchema", "value"),
    ]);
    stage(generateProtoFeature("enums"), [
      'import { EnumUserSchema, type EnumUser, type UserState } from "./enums_effect_grpc.js";',
      "const state: UserState = 1;",
      'const value: EnumUser = { id: "1", state, history: [state, 2] };',
      encodes("EnumUserSchema", "value"),
    ]);
    stage(generateProtoFeature("imported_messages", importedMessages), [
      'import type { ImportedUser } from "./imported_common_effect_grpc.js";',
      'import { GetImportedUserResponseSchema, type GetImportedUserResponse } from "./imported_messages_effect_grpc.js";',
      'const user: ImportedUser = { id: "1", name: "Ada" };',
      "const value: GetImportedUserResponse = { user, state: 1 };",
      encodes("GetImportedUserResponseSchema", "value"),
    ]);
    stage(generateProtoFeature("int64_bigint"), [
      'import { Int64ScalarsSchema, type Int64Scalars } from "./int64_bigint_effect_grpc.js";',
      "const value: Int64Scalars = { id: 1n, count: 2n, delta: -3n, hash: 4n, value: -5n };",
      encodes("Int64ScalarsSchema", "value"),
    ]);
    stage(generateProtoFeature("well_known_types"), [
      'import { Duration } from "effect";',
      "import {",
      "  Grpc$GoogleProtobufAnySchema,",
      "  Grpc$GoogleProtobufBoolValueSchema,",
      "  Grpc$GoogleProtobufDurationSchema,",
      "  Grpc$GoogleProtobufEmptySchema,",
      "  Grpc$GoogleProtobufStructSchema,",
      "  Grpc$GoogleProtobufTimestampSchema,",
      "  WellKnownValuesSchema,",
      "  type Grpc$GoogleProtobufAny,",
      "  type Grpc$GoogleProtobufBoolValue,",
      "  type Grpc$GoogleProtobufDuration,",
      "  type Grpc$GoogleProtobufEmpty,",
      "  type Grpc$GoogleProtobufStruct,",
      "  type Grpc$GoogleProtobufTimestamp,",
      "  type WellKnownValues,",
      '} from "./well_known_types_effect_grpc.js";',
      "const value: WellKnownValues = { createdAt: new Date(0), timeout: Duration.seconds(1), enabled: true };",
      "const timestamp: Grpc$GoogleProtobufTimestamp = new Date(0);",
      "const duration: Grpc$GoogleProtobufDuration = Duration.seconds(1);",
      "const boolValue: Grpc$GoogleProtobufBoolValue = true;",
      "const struct: Grpc$GoogleProtobufStruct = { nested: [1, null] };",
      'const any: Grpc$GoogleProtobufAny = { typeUrl: "type.googleapis.com/x.Y", value: new Uint8Array([1]) };',
      "const empty: Grpc$GoogleProtobufEmpty = {};",
      encodes("WellKnownValuesSchema", "value"),
      encodes("Grpc$GoogleProtobufTimestampSchema", "timestamp"),
      encodes("Grpc$GoogleProtobufDurationSchema", "duration"),
      encodes("Grpc$GoogleProtobufBoolValueSchema", "boolValue"),
      encodes("Grpc$GoogleProtobufStructSchema", "struct"),
      encodes("Grpc$GoogleProtobufAnySchema", "any"),
      encodes("Grpc$GoogleProtobufEmptySchema", "empty"),
    ]);
    stage(generateProtoFeature("field_shapes"), [
      'import { Duration } from "effect";',
      'import { FieldShapeValuesSchema, type FieldShapeValues } from "./field_shapes_effect_grpc.js";',
      "const value: FieldShapeValues = {",
      "  ratio: 1.5,",
      "  score: 2.5,",
      "  count: 3,",
      "  total: 4n,",
      "  size: 5,",
      "  serial: 6n,",
      '  label: "sample",',
      "  blob: new Uint8Array([1, 2]),",
      '  payload: { typeUrl: "type.googleapis.com/example.Payload", value: new Uint8Array([3, 4]) },',
      "  metadata: { enabled: true },",
      "  dynamicValue: { nested: false },",
      '  listValue: [1, "two"],',
      '  updateMask: "fooBar,baz",',
      '  choice: { case: "timeout", value: Duration.seconds(1) },',
      '  labelsByNumber: { 1: "one" },',
      "  statesByNumber: { 2: 1 },",
      "  statesByName: { ready: 1 },",
      '  childrenByNumber: { 3: { id: "child" } },',
      "  timestamps: [new Date(0)],",
      "  totals: [7n],",
      "  flagsByName: { on: true },",
      '  documents: [{ kind: "doc" }],',
      "  nothing: {},",
      "};",
      encodes("FieldShapeValuesSchema", "value"),
    ]);
    stage(generateProtoFeature("maps"), [
      'import { MapValuesSchema, type MapValues } from "./maps_effect_grpc.js";',
      'const value: MapValues = { labels: { env: "test" }, counts: { seen: 1 }, users: { one: { id: "1" } } };',
      encodes("MapValuesSchema", "value"),
    ]);
    stage(generateProtoFeature("oneofs"), [
      'import { SearchRequestSchema, type SearchRequest } from "./oneofs_effect_grpc.js";',
      'const value: SearchRequest = { query: { case: "user", value: { id: "1" } } };',
      "const unset: SearchRequest = { query: { case: undefined } };",
      encodes("SearchRequestSchema", "value"),
      encodes("SearchRequestSchema", "unset"),
    ]);
    stage(generateProtoFeature("nested_messages"), [
      "import {",
      "  NestedOuterSchema,",
      "  type NestedOuter,",
      "  type NestedOuter_Inner,",
      '} from "./nested_messages_effect_grpc.js";',
      'const inner: NestedOuter_Inner = { id: "1", status: 1 };',
      'const value: NestedOuter = { inner, items: [inner], byId: { one: inner }, choice: { case: "picked", value: inner } };',
      encodes("NestedOuterSchema", "value"),
    ]);
    stage(generateProtoFeature("cross_package", crossPackage), [
      'import type { CommonUser } from "./cross_package_common_effect_grpc.js";',
      'import { CrossPackageRequestSchema, type CrossPackageRequest } from "./cross_package_effect_grpc.js";',
      'const user: CommonUser = { id: "1", state: 1 };',
      "const value: CrossPackageRequest = {",
      "  user,",
      "  users: [user],",
      "  byId: { one: user },",
      "  state: 1,",
      "  states: [1],",
      '  choice: { case: "picked", value: user },',
      "};",
      encodes("CrossPackageRequestSchema", "value"),
    ]);
    stage(generateProtoFeature("optional_scalars"), [
      'import { OptionalScalarsSchema, type OptionalScalars } from "./optional_scalars_effect_grpc.js";',
      'const value: OptionalScalars = { name: "a", enabled: true, blob: new Uint8Array([1, 2]), score: 1, total: 2n, state: 1 };',
      "const empty: OptionalScalars = {};",
      encodes("OptionalScalarsSchema", "value"),
      encodes("OptionalScalarsSchema", "empty"),
    ]);
    // Cross-package same-name collision: the importing file redeclares the
    // generated name `Widget`, so the foreign schema and type arrive under
    // protoplugin's `$1` aliases. Only a typecheck proves the aliased import
    // block and the aliased body references agree.
    stage(generateProtoFeature("same_name", sameName), [
      'import { WidgetSchema as CommonWidgetSchema, type Widget as CommonWidget } from "./same_name_common_effect_grpc.js";',
      'import { WidgetSchema, type Widget } from "./same_name_effect_grpc.js";',
      'const common: CommonWidget = { id: "common" };',
      'const value: Widget = { id: "1", parent: common };',
      encodes("WidgetSchema", "value"),
      encodes("CommonWidgetSchema", "common"),
    ]);
    // Every message in this fixture is a legal proto name shadowing something
    // the generator introduces itself: as a method input/output it was read
    // back as the well-known it is named after, which declared its schema and
    // type a second time. Only a typecheck sees duplicate declarations.
    stage(generateProtoFeature("bytes_collision"), [
      "import {",
      "  BytesSchema,",
      "  GrpcGoogleProtobufEmptySchema,",
      "  GrpcGoogleProtobufTimestampSchema,",
      "  type Bytes,",
      "  type Choice,",
      "  type Grpc$GoogleProtobufTimestamp,",
      "  type GrpcGoogleProtobufBoolValue,",
      "  type GrpcGoogleProtobufEmpty,",
      "  type GrpcGoogleProtobufTimestamp,",
      "  type Shadow,",
      '} from "./bytes_collision_effect_grpc.js";',
      "const value: Bytes = { data: new Uint8Array([1, 2]) };",
      'const choice: Choice = { pick: { case: "blob", value } };',
      "const shadow: Shadow = { shadowed: { at: new Date(0) } };",
      "const shadowedTimestamp: GrpcGoogleProtobufTimestamp = { at: new Date(0) };",
      "const shadowedBoolValue: GrpcGoogleProtobufBoolValue = { enabled: true };",
      'const shadowedEmpty: GrpcGoogleProtobufEmpty = { label: "b" };',
      // The well-known the messages above are named after, in the same file.
      "const timestamp: Grpc$GoogleProtobufTimestamp = new Date(0);",
      "void [choice, shadow, shadowedBoolValue, timestamp];",
      encodes("BytesSchema", "value"),
      encodes("GrpcGoogleProtobufTimestampSchema", "shadowedTimestamp"),
      encodes("GrpcGoogleProtobufEmptySchema", "shadowedEmpty"),
    ]);

    runTypecheck();
  }, 120_000);

  it("round-trips repeated scalar fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("repeated_scalars"),
      "RepeatedScalarFeatureGrpcRegistry",
      "Echo",
      "RepeatedScalars",
    );

    expect(codec.decode(codec.message())).toEqual({
      tags: [],
      flags: [],
      blobs: [],
      scores: [],
      counts: [],
      ratios: [],
      weights: [],
    });
    const value = {
      tags: ["alpha", "beta"],
      flags: [true, false],
      blobs: [new Uint8Array([1, 2])],
      scores: [1, -2],
      counts: [3, 4],
      ratios: [1.5],
      weights: [2.5],
    };
    expect(codec.encode(value)).toMatchObject(value);
    expect(codec.roundTrip(value)).toEqual(value);
  });

  it("round-trips repeated same-file message fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("repeated_messages"),
      "RepeatedMessageFeatureGrpcRegistry",
      "Echo",
      "UserList",
    );

    expect(codec.decode(codec.message())).toEqual({ users: [] });
    const value = { users: [{ id: "1", addresses: [{ city: "Berlin" }] }] };
    expect(codec.roundTrip(value)).toEqual(value);
  });

  it("round-trips enum fields and accepts forward-compatible values", async () => {
    const codec = await methodCodec(
      generateProtoFeature("enums"),
      "EnumFeatureGrpcRegistry",
      "Echo",
      "EnumUser",
    );

    expect(codec.roundTrip({ id: "1", state: 1, history: [] })).toEqual({
      id: "1",
      state: 1,
      history: [],
    });
    const unknownValues = { id: "1", state: 99, history: [1, 2, 99] };
    expect(codec.roundTrip(unknownValues)).toEqual(unknownValues);
  });

  it("round-trips imported same-package message fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("imported_messages", importedMessages),
      "ImportedMessageFeatureGrpcRegistry",
      "Echo",
      "GetImportedUserResponse",
    );

    const value = { user: { id: "1", name: "Ada" }, state: 1 };
    expect(codec.roundTrip(value)).toEqual(value);
  });

  it("round-trips 64-bit scalar fields as bigint", async () => {
    const codec = await methodCodec(
      generateProtoFeature("int64_bigint"),
      "Int64BigintFeatureGrpcRegistry",
      "Echo",
      "Int64Scalars",
    );
    const value = { id: 1n, count: 2n, delta: -3n, hash: 4n, value: -5n };

    expect(codec.encode(value)).toMatchObject(value);
    expect(codec.roundTrip(value)).toEqual(value);
    expect(() => codec.encode({ ...value, count: -1n })).toThrow();
    expect(() => codec.decode({ ...value, count: -1n })).toThrow();
  });

  it("round-trips well-known fields and method types", async () => {
    const feature = generateProtoFeature("well_known_types");
    const codec = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "Echo",
      "WellKnownValues",
    );

    // Wrappers in a singular field arrive unwrapped from protobuf-es.
    const value = {
      createdAt: new Date(1500),
      timeout: Duration.millis(2250),
      enabled: true,
    };
    expect(codec.encode(value)).toMatchObject({
      createdAt: { seconds: 1n, nanos: 500_000_000 },
      timeout: { seconds: 2n, nanos: 250_000_000 },
      enabled: true,
    });
    const decoded = codec.roundTrip(value) as typeof value;
    expect(decoded.createdAt).toEqual(new Date(1500));
    expect(Duration.toMillis(decoded.timeout)).toBe(2250);
    expect(decoded.enabled).toBe(true);
    expect(codec.decode(codec.message())).toEqual({});
    // Timestamps truncate to milliseconds; Durations keep every nanosecond.
    expect(
      codec.decode(
        codec.message({
          createdAt: { nanos: 1_999_999 },
          timeout: { nanos: 1 },
        }),
      ),
    ).toEqual({ createdAt: new Date(1), timeout: Duration.nanos(1n) });

    const timestamp = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoTimestamp",
      TimestampSchema,
    );
    expect(timestamp.roundTrip(new Date(1500))).toEqual(new Date(1500));

    const duration = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoDuration",
      DurationSchema,
    );
    expect(duration.encode(Duration.nanos(1n))).toMatchObject({
      seconds: 0n,
      nanos: 1,
    });
    expect(duration.roundTrip(Duration.nanos(1n))).toEqual(Duration.nanos(1n));

    // As a method type a wrapper stays its `{ value }` message.
    const boolValue = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoBoolValue",
      BoolValueSchema,
    );
    expect(boolValue.encode(false)).toMatchObject({ value: false });
    expect(boolValue.decode(boolValue.message())).toBe(false);
    expect(boolValue.roundTrip(true)).toBe(true);

    // As a method type a Struct is the real message, decoded to JSON.
    const struct = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoStruct",
      StructSchema,
    );
    const json = { name: "Ada", tags: ["a", 1, null], nested: { ok: true } };
    expect(struct.encode(json)).toMatchObject({
      fields: { name: { kind: { case: "stringValue", value: "Ada" } } },
    });
    expect(struct.roundTrip(json)).toEqual(json);

    const any = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoAny",
      AnySchema,
    );
    const packed = {
      typeUrl: "type.googleapis.com/example.Payload",
      value: new Uint8Array([3, 4]),
    };
    expect(any.roundTrip(packed)).toEqual(packed);

    const empty = await methodCodec(
      feature,
      "WellKnownTypeFeatureGrpcRegistry",
      "EchoEmpty",
      EmptySchema,
    );
    expect(empty.decode(empty.message())).toStrictEqual({});
    expect(empty.roundTrip({})).toStrictEqual({});
  });

  it("round-trips comprehensive field shapes", async () => {
    const codec = await methodCodec(
      generateProtoFeature("field_shapes"),
      "FieldShapeFeatureGrpcRegistry",
      "Echo",
      "FieldShapeValues",
    );
    const value = {
      ratio: 1.5,
      score: 2.5,
      count: 3,
      total: 4n,
      size: 5,
      serial: 6n,
      label: "sample",
      blob: new Uint8Array([1, 2]),
      payload: {
        typeUrl: "type.googleapis.com/example.Payload",
        value: new Uint8Array([3, 4]),
      },
      metadata: { enabled: true, nested: { list: [1, "two", null] } },
      dynamicValue: { nested: false },
      listValue: [1, "two"],
      updateMask: "fooBar,baz",
      choice: { case: "state", value: 1 },
      labelsByNumber: { 1: "one" },
      statesByNumber: { 2: 1 },
      statesByName: { ready: 1 },
      childrenByNumber: { 3: { id: "child" } },
      timestamps: [new Date(1000), new Date(2000)],
      totals: [7n, 0n],
      flagsByName: { on: true, off: false },
      documents: [{ kind: "doc" }, {}],
      nothing: {},
    };

    // The protobuf-es shape: wrappers unwrapped only in singular fields,
    // Struct fields as JSON objects, everything else as its message.
    expect(codec.encode(value)).toMatchObject({
      ratio: 1.5,
      total: 4n,
      blob: new Uint8Array([1, 2]),
      payload: { value: new Uint8Array([3, 4]) },
      metadata: { enabled: true },
      dynamicValue: {
        kind: { case: "structValue", value: { fields: expect.anything() } },
      },
      listValue: { values: [expect.anything(), expect.anything()] },
      updateMask: { paths: ["foo_bar", "baz"] },
      timestamps: [{ seconds: 1n }, { seconds: 2n }],
      totals: [{ value: 7n }, { value: 0n }],
      flagsByName: { on: { value: true }, off: { value: false } },
      documents: [{ kind: "doc" }, {}],
    });
    expect(codec.roundTrip(value)).toEqual(value);

    const choice = (choice: unknown) =>
      (codec.roundTrip({ ...value, choice }) as { readonly choice: unknown })
        .choice;
    expect(choice({ case: "timeout", value: Duration.seconds(1) })).toEqual({
      case: "timeout",
      value: Duration.nanos(1_000_000_000n),
    });
    expect(choice({ case: "createdAt", value: new Date(5) })).toEqual({
      case: "createdAt",
      value: new Date(5),
    });
    expect(choice({ case: "details", value: { a: [1] } })).toEqual({
      case: "details",
      value: { a: [1] },
    });
    // A wrapper oneof member stays its `{ value }` message in protobuf-es.
    expect(
      codec.encode({ ...value, choice: { case: "note", value: "hello" } }),
    ).toMatchObject({ choice: { case: "note", value: { value: "hello" } } });
    expect(choice({ case: "note", value: "hello" })).toEqual({
      case: "note",
      value: "hello",
    });
  });

  it("round-trips string-key map fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("maps"),
      "MapFeatureGrpcRegistry",
      "Echo",
      "MapValues",
    );

    expect(codec.decode(codec.message())).toEqual({
      labels: {},
      counts: {},
      users: {},
    });
    const value = {
      labels: { env: "test" },
      counts: { seen: 1 },
      users: { one: { id: "1" } },
    };
    expect(codec.roundTrip(value)).toEqual(value);
  });

  it("round-trips oneof fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("oneofs"),
      "OneofFeatureGrpcRegistry",
      "Echo",
      "SearchRequest",
    );

    expect(codec.decode(codec.message())).toEqual({
      query: { case: undefined },
    });
    for (const query of [
      { case: undefined },
      { case: "id", value: "1" },
      { case: "email", value: "a@example.com" },
      { case: "user", value: { id: "1" } },
    ]) {
      expect(codec.roundTrip({ query })).toEqual({ query });
    }
    expect(() =>
      codec.encode({ query: { case: "missing", value: "x" } }),
    ).toThrow();
  });

  it("round-trips nested message and nested enum fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("nested_messages"),
      "NestedMessageFeatureGrpcRegistry",
      "Echo",
      "NestedOuter",
    );

    const inner = { id: "1", status: 1 };
    const value = {
      inner,
      items: [inner, { id: "2", status: 99 }],
      byId: { one: inner },
      choice: { case: "picked", value: inner },
    };
    expect(codec.roundTrip(value)).toEqual(value);
    expect(codec.decode(codec.message())).toEqual({
      items: [],
      byId: {},
      choice: { case: undefined },
    });
  });

  it("round-trips cross-package imported message and enum fields", async () => {
    const feature = generateProtoFeature("cross_package", crossPackage);
    const codec = await methodCodec(
      feature,
      "CrossPackageFeatureGrpcRegistry",
      "Echo",
      "CrossPackageRequest",
    );

    const user = { id: "1", state: 1 };
    const value = {
      user,
      users: [user],
      byId: { one: user },
      state: 1,
      states: [1, 99],
      choice: { case: "picked", value: user },
    };
    expect(codec.roundTrip(value)).toEqual(value);
    expect(codec.decode(codec.message())).toEqual({
      users: [],
      byId: {},
      state: 0,
      states: [],
      choice: { case: undefined },
    });

    const { CommonUserSchema } = await import(
      pathToFileURL(`${feature.outputDir}/cross_package_common_pb.ts`).href
    );
    const getUser = await methodCodec(
      feature,
      "CrossPackageFeatureGrpcRegistry",
      "GetUser",
      CommonUserSchema,
    );
    expect(getUser.roundTrip(user)).toEqual(user);
  });

  // A method type named after a well-known must still convert as the message
  // it is: the wrapper codec would have made this `{ value: … }`, the Empty
  // codec dropped its field — neither shape a typecheck can rule out.
  it("keeps messages named after a well-known on their own schemas", async () => {
    const feature = generateProtoFeature("bytes_collision");
    const codecFor = (method: string, message: string) =>
      methodCodec(
        feature,
        "BytesCollisionFeatureGrpcRegistry",
        method,
        message,
      );

    const boolValue = await codecFor(
      "EchoShadowedBoolValue",
      "GrpcGoogleProtobufBoolValue",
    );
    expect(boolValue.encode({ enabled: true })).toMatchObject({
      enabled: true,
    });
    expect(boolValue.roundTrip({ enabled: true })).toEqual({ enabled: true });

    const empty = await codecFor(
      "EchoShadowedEmpty",
      "GrpcGoogleProtobufEmpty",
    );
    expect(empty.roundTrip({ label: "b" })).toEqual({ label: "b" });

    // The shadow's `at` field and the well-known it is named after are the
    // same real Timestamp, decoded the same way from either direction.
    const shadowed = await codecFor(
      "EchoShadowedTimestamp",
      "GrpcGoogleProtobufTimestamp",
    );
    expect(shadowed.roundTrip({ at: new Date(1000) })).toEqual({
      at: new Date(1000),
    });
    const timestamp = await methodCodec(
      feature,
      "BytesCollisionFeatureGrpcRegistry",
      "EchoTimestamp",
      TimestampSchema,
    );
    expect(timestamp.roundTrip(new Date(1000))).toEqual(new Date(1000));

    const bytes = await codecFor("Echo", "Bytes");
    const data = { data: new Uint8Array([1, 2]) };
    expect(bytes.roundTrip(data)).toEqual(data);
    const choice = await codecFor("EchoChoice", "Choice");
    const pick = { pick: { case: "blob", value: data } };
    expect(choice.roundTrip(pick)).toEqual(pick);
  });

  it("round-trips optional scalar and enum fields", async () => {
    const codec = await methodCodec(
      generateProtoFeature("optional_scalars"),
      "OptionalScalarFeatureGrpcRegistry",
      "Echo",
      "OptionalScalars",
    );

    const value = {
      name: "a",
      enabled: true,
      blob: new Uint8Array([1, 2]),
      score: 1,
      total: 2n,
      state: 1,
    };
    expect(codec.roundTrip(value)).toEqual(value);
    // Unset explicit-presence fields stay unset, distinct from zero values.
    const zero = {
      name: "",
      enabled: false,
      blob: new Uint8Array(),
      score: 0,
      total: 0n,
      state: 0,
    };
    expect(codec.roundTrip(zero)).toEqual(zero);
    expect(codec.decode(codec.message())).toEqual({});
    expect(codec.roundTrip({})).toEqual({});
  });

  it("decodes field-less messages to a plain empty object", async () => {
    const codec = await methodCodec(
      generateProtoFeature("empty_messages"),
      "EmptyMessageFeatureGrpcRegistry",
      "GetStatus",
      "GetStatusRequest",
    );

    // No protobuf-es `$typeName` leaks into the domain value.
    expect(codec.decode(codec.message())).toStrictEqual({});
    expect(codec.roundTrip({})).toStrictEqual({});

    // Nor from a field-less message nested in a field.
    expect(
      Schema.decodeUnknownSync(codec.generated.GetStatusResponseSchema)(
        create(codec.pb.GetStatusResponseSchema, {
          status: "ok",
          request: {},
        }),
      ),
    ).toStrictEqual({ status: "ok", request: {} });
  });
});
