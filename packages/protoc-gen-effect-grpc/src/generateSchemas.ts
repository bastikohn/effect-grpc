import type { Printable } from "@bufbuild/protoplugin";

import type {
  EnumFieldModel,
  FieldModel,
  FieldValueModel,
  GeneratorFile,
  MessageFieldModel,
  MessageModel,
  ScalarKind,
} from "./types.js";
import { exportDecl, joinPrintables } from "./printing.js";
import * as sym from "./symbols.js";
import type { WellKnownKind } from "./wellKnown.js";

/** The effect `Schema` namespace import followed by raw text. */
const S = (rest: string): Printable => [sym.Schema, rest];

/** A codec from the runtime's `GrpcSchema` module. */
const G = (name: string): Printable => [sym.GrpcSchema, `.${name}`];

export const generateSchemas = (
  file: GeneratorFile,
): ReadonlyArray<Printable> => {
  const recursiveEdges = findRecursiveEdges(file.messages);
  return [
    ...file.enums.flatMap((desc) => typedSchema(desc.name, S(".Number"))),
    ...file.messages.flatMap((message) =>
      message.fields.length === 0
        ? typedSchema(message.name, G("Empty"))
        : [
            // An opaque struct: the plain struct schema at runtime, whose
            // `Type` is named after the message in every signature.
            [
              exportDecl("class", message.name),
              " extends ",
              S(`.Opaque<${message.name}>()(`),
            ],
            ["  ", S(".Struct({")],
            ...message.fields.map(
              (field): Printable => [
                `    ${propertyKey(field.name)}: `,
                fieldSchema(field, message.name, recursiveEdges),
                ",",
              ],
            ),
            "  }),",
            ") {}",
            "",
          ],
    ),
  ];
};

// A local name such as `1foo` (from proto field `_1foo`) is no identifier.
const propertyKey = (name: string) =>
  /^[A-Za-z_$][\w$]*$/.test(name) ? name : JSON.stringify(name);

/** `export const <name> = <schema>;` and its decoded type of the same name. */
const typedSchema = (
  name: string,
  schema: Printable,
): ReadonlyArray<Printable> => [
  [exportDecl("const", name), " = ", schema, ";"],
  [exportDecl("type", name), ` = typeof ${name}.Type;`],
  "",
];

const fieldSchema = (
  field: FieldModel,
  messageName: string,
  recursiveEdges: ReadonlySet<string>,
): Printable => {
  switch (field.kind) {
    case "scalar": {
      const schema = scalarSchema(field.type, field.unsigned);
      return field.optional ? optional(schema) : schema;
    }
    case "message": {
      const schema = messageSchema(field, messageName, recursiveEdges);
      return field.optional ? optional(schema) : schema;
    }
    case "enum":
      return field.optional
        ? optional(enumSchemaRef(field))
        : enumSchemaRef(field);
    case "well-known": {
      const schema = wellKnownFieldSchema(field.type, true);
      return field.optional ? optional(schema) : schema;
    }
    case "list":
      return [
        S(".Array("),
        valueSchema(field.item, messageName, recursiveEdges),
        ")",
      ];
    case "map": {
      const record: Printable = [
        S(".Record("),
        mapKeySchema(field.key.type),
        ", ",
        valueSchema(field.value, messageName, recursiveEdges),
        ")",
      ];
      // protobuf-es writes every bool key but "false" as `true`. A narrower
      // key schema would silently drop other keys, so the record refuses them.
      return field.key.type === "boolean"
        ? [
            record,
            ".check(",
            S(".isPropertyNames("),
            S('.Literals(["true", "false"])))'),
          ]
        : record;
    }
    case "oneof":
      return [
        S(".Union(["),
        joinPrintables(
          [
            ...field.cases.map(
              (oneofCase): Printable => [
                S(".Struct({ case: "),
                S(`.Literal("${oneofCase.name}"), value: `),
                valueSchema(oneofCase.value, messageName, recursiveEdges),
                " })",
              ],
            ),
            [
              S(".Struct({ case: "),
              S(".Undefined, value: "),
              S(".optional("),
              S(".Undefined) })"),
            ],
          ],
          ", ",
        ),
        "])",
      ];
  }
};

const optional = (schema: Printable): Printable => [
  S(".optional("),
  schema,
  ")",
];

const valueSchema = (
  field: FieldValueModel,
  messageName: string,
  recursiveEdges: ReadonlySet<string>,
): Printable => {
  switch (field.kind) {
    case "scalar":
      return scalarSchema(field.type, field.unsigned);
    case "message":
      return messageSchema(field, messageName, recursiveEdges);
    case "enum":
      return enumSchemaRef(field);
    case "well-known":
      return wellKnownFieldSchema(field.type, false);
  }
};

const enumSchemaRef = (field: EnumFieldModel): Printable =>
  field.importedFrom === undefined
    ? field.enumName
    : sym.effectValue(field.importedFrom, field.enumName);

const messageSchema = (
  field: MessageFieldModel,
  currentMessageName: string,
  recursiveEdges: ReadonlySet<string>,
): Printable => {
  const name = field.messageName;
  if (field.importedFrom !== undefined) {
    return sym.effectValue(field.importedFrom, name);
  }
  // Declaration order is not dependency order, so every local reference is
  // deferred; a recursive edge must also annotate its type to break the
  // cycle in inference.
  return recursiveEdges.has(`${currentMessageName}->${name}`)
    ? [S(".suspend((): "), S(`.Codec<${name}, unknown> => ${name})`)]
    : S(`.suspend((): typeof ${name} => ${name})`);
};

const mapKeySchema = (
  type: Extract<FieldModel, { readonly kind: "map" }>["key"]["type"],
): Printable => {
  switch (type) {
    case "number":
      return S(".Number");
    case "string":
    case "boolean":
      return S(".String");
  }
};

const scalarSchema = (type: ScalarKind, unsigned?: boolean): Printable => {
  switch (type) {
    case "string":
      return S(".String");
    case "number":
      return S(".Number");
    case "boolean":
      return S(".Boolean");
    case "bytes":
      return S(".Uint8Array");
    case "bigint":
      return unsigned
        ? [S(".BigInt.check("), S(".isGreaterThanOrEqualToBigInt(0n))")]
        : S(".BigInt");
    // protobuf-es's own int64 string check: anything else fails inside the
    // serializer, past the codec.
    case "decimal":
      return [
        S(".String.check("),
        S(`.isPattern(/^${unsigned ? "" : "-?"}[0-9]+$/))`),
      ];
  }
};

/**
 * A well-known type in a field, shaped as protobuf-es represents it there:
 * a `Struct` field is always a JSON object, and a wrapper in a singular
 * field (not a oneof member) is unwrapped to its bare value. Everywhere else
 * — and every other type — is the message, decoded by its `GrpcSchema` codec.
 */
const wellKnownFieldSchema = (
  type: WellKnownKind,
  singular: boolean,
): Printable => {
  if (type === "Struct") return G("JsonObject");
  if (!singular) return G(type);
  switch (type) {
    case "DoubleValue":
    case "FloatValue":
    case "Int32Value":
    case "UInt32Value":
      return scalarSchema("number");
    case "Int64Value":
      return scalarSchema("bigint");
    case "UInt64Value":
      return scalarSchema("bigint", true);
    case "BoolValue":
      return scalarSchema("boolean");
    case "StringValue":
      return scalarSchema("string");
    case "BytesValue":
      return scalarSchema("bytes");
    default:
      return G(type);
  }
};

/** The local messages a message's fields reference. */
const messageDependencies = (message: MessageModel) =>
  message.fields.flatMap((field) =>
    fieldValues(field).flatMap((value) =>
      value.kind === "message" && value.importedFrom === undefined
        ? [value.messageName]
        : [],
    ),
  );

const fieldValues = (field: FieldModel): ReadonlyArray<FieldValueModel> => {
  switch (field.kind) {
    case "list":
      return [field.item];
    case "map":
      return [field.value];
    case "oneof":
      return field.cases.map((oneofCase) => oneofCase.value);
    default:
      return [field];
  }
};

/** `A->B` edges that participate in a cycle and need `Schema.suspend`. */
const findRecursiveEdges = (messages: ReadonlyArray<MessageModel>) => {
  const dependenciesByMessage = new Map(
    messages.map((message) => [message.name, messageDependencies(message)]),
  );
  const recursiveEdges = new Set<string>();

  const hasPath = (
    from: string,
    to: string,
    seen = new Set<string>(),
  ): boolean => {
    if (from === to) return true;
    if (seen.has(from)) return false;
    seen.add(from);
    return (dependenciesByMessage.get(from) ?? []).some((dependency) =>
      hasPath(dependency, to, seen),
    );
  };

  for (const message of messages) {
    for (const dependency of dependenciesByMessage.get(message.name) ?? []) {
      if (hasPath(dependency, message.name)) {
        recursiveEdges.add(`${message.name}->${dependency}`);
      }
    }
  }
  return recursiveEdges;
};
