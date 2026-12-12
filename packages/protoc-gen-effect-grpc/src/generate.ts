import { safeIdentifier, type Printable } from "@bufbuild/protoplugin";

import { generateSchemas } from "./generateSchemas.js";
import { clientName } from "./naming.js";
import { exportDecl } from "./printing.js";
import * as sym from "./symbols.js";
import type { GeneratorFile, MethodTypeModel } from "./types.js";

/**
 * One printable per generated line, printed into protoplugin's
 * `GeneratedFile` (which appends the newlines). Imports are a consequence of
 * printing: emitters reference external names as `ImportSymbol`s, and
 * protoplugin emits exactly the import statements for the symbols actually
 * printed — with paths relativized, extensions rewritten per the
 * `import_extension` option, type-only imports split out, and colliding
 * foreign names aliased.
 *
 * A file holds the message and enum schemas and, per service, its
 * `GrpcService` definition and client. Everything else — client methods,
 * handler types, routing — the runtime derives from the definition.
 */
export const generateFile = (file: GeneratorFile): ReadonlyArray<Printable> => {
  assertUsableNames(file);
  return [
    ...generateSchemas(file),
    ...file.services.flatMap((service): ReadonlyArray<Printable> => {
      const client = clientName(service.name);
      return [
        [
          exportDecl("const", service.name),
          " = ",
          sym.GrpcService,
          ".make(",
          // protoc-gen-es's export name for the descriptor, which protoplugin
          // `$`-suffixes on collisions and reserved words.
          { kind: "es_desc_ref", desc: service.desc },
          ", {",
        ],
        ...service.methods.map(
          (method): Printable => [
            `  ${method.localName}: { input: `,
            methodSchemaRef(method.inputType),
            ", output: ",
            methodSchemaRef(method.outputType),
            " },",
          ],
        ),
        "});",
        "",
        [
          exportDecl("class", client),
          " extends ",
          sym.Context,
          `.Service<${client}, `,
          sym.GrpcClient,
          `.Client<typeof ${service.name}>>()("${service.desc.typeName}/Client") {`,
        ],
        [
          "  static readonly layer = ",
          sym.Layer,
          `.effect(${client}, `,
          sym.GrpcClient,
          `.make(${service.name}));`,
        ],
        [
          "  static readonly layerTest = ",
          sym.GrpcClient,
          `.layerTest(${client}, ${service.name});`,
        ],
        "}",
        "",
      ];
    }),
  ];
};

/**
 * As a method input/output every well-known type is its message, so each
 * one is the `GrpcSchema` codec of the same name.
 */
const methodSchemaRef = (type: MethodTypeModel): Printable =>
  "wellKnown" in type
    ? [sym.GrpcSchema, `.${type.wellKnown}`]
    : type.importedFrom === undefined
      ? type.name
      : sym.effectValue(type.importedFrom, type.name);

// Reserved words protoplugin's `safeIdentifier` lets through that are still
// no legal class, const or type name in a strict-mode TypeScript module.
const reservedNames = new Set([
  "eval",
  "arguments",
  "await",
  "undefined",
  "unknown",
  "any",
  "never",
  "symbol",
]);

/**
 * Every generated declaration shares the file's namespace, so e.g. a message
 * named like a generated client (`UserServiceClient`) would be declared
 * twice: protoplugin aliases colliding imports, never local declarations.
 * Names are public API, so reserved words are rejected rather than renamed.
 */
const assertUsableNames = (file: GeneratorFile) => {
  const names = [
    ...[...file.enums, ...file.messages, ...file.services].map(
      (declaration) => declaration.name,
    ),
    ...file.services.map((service) => clientName(service.name)),
  ];
  const reserved = names.find(
    (name) => safeIdentifier(name) !== name || reservedNames.has(name),
  );
  if (reserved !== undefined) {
    throw new Error(
      `${file.protoFileName}: the generated name ${reserved} is a reserved word in JavaScript or TypeScript; rename the message, enum or service.`,
    );
  }
  const duplicate = names.find((name, index) => names.indexOf(name) !== index);
  if (duplicate !== undefined) {
    throw new Error(
      `${file.protoFileName}: the generated name ${duplicate} is declared twice; rename the message, enum or service that collides with it.`,
    );
  }
};
