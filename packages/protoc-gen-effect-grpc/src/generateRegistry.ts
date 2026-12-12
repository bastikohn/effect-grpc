import type { Printable } from "@bufbuild/protoplugin";

import { serviceRegistryName } from "./naming.js";
import { exportDecl } from "./printing.js";
import * as sym from "./symbols.js";
import type { GeneratorFile, MethodTypeModel } from "./types.js";

export const generateRegistry = (
  file: GeneratorFile,
): ReadonlyArray<Printable> =>
  file.services.flatMap(
    (service): ReadonlyArray<Printable> => [
      [
        exportDecl("const", serviceRegistryName(service.name)),
        " = new Map<string, ",
        sym.GrpcMethodRegistry,
        ".GrpcMethodEntry>([",
      ],
      ...service.methods.flatMap(
        (method): ReadonlyArray<Printable> => [
          "  [",
          `    "${service.typeName}/${method.name}",`,
          "    {",
          `      kind: "${method.kind}",`,
          `      tag: "${service.typeName}/${method.name}",`,
          [
            "      service: ",
            sym.pbValue(file.protoFileName, service.name),
            ",",
          ],
          `      localName: "${method.localName}",`,
          ["      payloadSchema: ", methodSchemaRef(method.inputType), ","],
          ["      successSchema: ", methodSchemaRef(method.outputType), ","],
          "    },",
          "  ],",
        ],
      ),
      "]);",
      "",
    ],
  );

/** A method type's schema: local text or an import from its source file. */
const methodSchemaRef = (type: MethodTypeModel): Printable =>
  type.importedFrom === undefined
    ? `${type.name}Schema`
    : sym.effectValue(type.importedFrom, `${type.name}Schema`);
