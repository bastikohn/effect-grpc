import type { Printable } from "@bufbuild/protoplugin";

import type {
  EnumFieldModel,
  EnumModel,
  FieldModel,
  FieldValueModel,
  GeneratorFile,
  MessageFieldModel,
  MessageModel,
  ScalarKind,
} from "./types.js";
import { grpcWellKnownName } from "./naming.js";
import { exportDecl, joinPrintables } from "./printing.js";
import * as sym from "./symbols.js";
import { wellKnownKinds, type WellKnownKind } from "./wellKnown.js";

/** The effect `Schema` namespace import followed by raw text. */
const S = (rest: string): Printable => [sym.Schema, rest];

/** A codec from the runtime's `GrpcSchema` module. */
const G = (name: string): Printable => [sym.GrpcSchema, `.${name}`];

export const generateSchemas = (
  file: GeneratorFile,
): ReadonlyArray<Printable> => {
  const recursiveEdges = findRecursiveEdges(file.messages);
  const wellKnownMethodTypes = new Set(
    file.services.flatMap((service) =>
      service.methods.flatMap((method) => [
        method.inputType.wellKnown,
        method.outputType.wellKnown,
      ]),
    ),
  );
  return [
    ...wellKnownKinds
      .filter((type) => wellKnownMethodTypes.has(type))
      .flatMap((type) =>
        // As a method input/output every well-known type is its message,
        // so each one is the `GrpcSchema` codec of the same name.
        namedSchema(grpcWellKnownName(type), G(type)),
      ),
    ...file.enums.flatMap(enumSchema),
    ...file.messages.flatMap((message) =>
      namedSchema(
        message.name,
        message.fields.length === 0
          ? G("Empty")
          : [
              S(".Struct({\n"),
              ...message.fields.map(
                (field): Printable => [
                  `  ${field.name}: `,
                  fieldSchema(field, message.name, recursiveEdges),
                  ",\n",
                ],
              ),
              "})",
            ],
      ),
    ),
  ];
};

/** `export const <name>Schema = <schema>;` and its decoded type. */
const namedSchema = (
  name: string,
  schema: Printable,
): ReadonlyArray<Printable> => [
  [exportDecl("const", `${name}Schema`), " = ", schema, ";"],
  [exportDecl("type", name), " = ", S(`.Schema.Type<typeof ${name}Schema>;`)],
  "",
];

const enumSchema = (field: EnumModel): ReadonlyArray<Printable> => [
  [exportDecl("const", `${field.name}Schema`), " = ", S(".Number;")],
  [exportDecl("type", field.name), " = number;"],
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
    case "map":
      return [
        S(".Record("),
        mapKeySchema(field.key.type),
        ", ",
        valueSchema(field.value, messageName, recursiveEdges),
        ")",
      ];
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
    ? `${field.enumName}Schema`
    : sym.effectValue(field.importedFrom, `${field.enumName}Schema`);

const messageSchema = (
  field: MessageFieldModel,
  currentMessageName: string,
  recursiveEdges: ReadonlySet<string>,
): Printable =>
  field.importedFrom === undefined
    ? recursiveEdges.has(`${currentMessageName}->${field.messageName}`)
      ? [
          S(".suspend((): "),
          S(
            `.Codec<unknown, unknown, never, never> => ${field.messageName}Schema)`,
          ),
        ]
      : S(
          `.suspend((): typeof ${field.messageName}Schema => ${field.messageName}Schema)`,
        )
    : sym.effectValue(field.importedFrom, `${field.messageName}Schema`);

const mapKeySchema = (
  type: Extract<FieldModel, { readonly kind: "map" }>["key"]["type"],
): Printable => {
  switch (type) {
    case "number":
      return S(".Number");
    case "string":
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
