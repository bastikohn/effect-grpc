/**
 * The supported `google.protobuf.*` types. The protobuf type name *is* the
 * kind, and every kind has a codec of the same name in the runtime's
 * `GrpcSchema` module, so no name derivation is needed anywhere.
 */
export const wellKnownKinds = [
  "Empty",
  "Timestamp",
  "Duration",
  "DoubleValue",
  "FloatValue",
  "Int64Value",
  "UInt64Value",
  "Int32Value",
  "UInt32Value",
  "BoolValue",
  "StringValue",
  "BytesValue",
  "Any",
  "Struct",
  "Value",
  "ListValue",
  "FieldMask",
] as const;

export type WellKnownKind = (typeof wellKnownKinds)[number];

const packagePrefix = "google.protobuf.";

export const wellKnownKind = (typeName: string): WellKnownKind | undefined => {
  const name = typeName.startsWith(packagePrefix)
    ? typeName.slice(packagePrefix.length)
    : undefined;
  return name !== undefined &&
    (wellKnownKinds as ReadonlyArray<string>).includes(name)
    ? (name as WellKnownKind)
    : undefined;
};
