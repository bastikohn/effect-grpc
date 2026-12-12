import { create } from "@bufbuild/protobuf";
import {
  CodeGeneratorRequestSchema,
  type DescriptorProto,
  DescriptorProtoSchema,
  type EnumDescriptorProto,
  EnumDescriptorProtoSchema,
  EnumValueDescriptorProtoSchema,
  FieldDescriptorProto_Label,
  FieldDescriptorProto_Type,
  type FileDescriptorProto,
  FieldDescriptorProtoSchema,
  file_google_protobuf_any,
  file_google_protobuf_duration,
  file_google_protobuf_empty,
  file_google_protobuf_struct,
  file_google_protobuf_wrappers,
  FileDescriptorProtoSchema,
  MessageOptionsSchema,
  type MethodDescriptorProto,
  MethodDescriptorProtoSchema,
  type OneofDescriptorProto,
  OneofDescriptorProtoSchema,
  ServiceDescriptorProtoSchema,
} from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";

import { plugin } from "../src/pluginDefinition.js";

describe("plugin fixture", () => {
  // The snapshot pins the whole emission for all four method kinds: call
  // kinds come from the descriptor, so the service definition reads the same
  // for each, and no server code is generated at all.
  it("generates schemas, a service definition, and a client", () => {
    const response = plugin.run(
      fixtureRequest(undefined, {
        extraMethods: [
          create(MethodDescriptorProtoSchema, {
            name: "WatchUsers",
            inputType: ".demo.v1.GetUserRequest",
            outputType: ".demo.v1.User",
            serverStreaming: true,
          }),
          create(MethodDescriptorProtoSchema, {
            name: "UploadUsers",
            inputType: ".demo.v1.User",
            outputType: ".demo.v1.GetUserResponse",
            clientStreaming: true,
          }),
          create(MethodDescriptorProtoSchema, {
            name: "ChatUsers",
            inputType: ".demo.v1.User",
            outputType: ".demo.v1.User",
            clientStreaming: true,
            serverStreaming: true,
          }),
        ],
      }),
    );

    const content = response.file[0]?.content;
    expect(content).toContain(
      "user: Schema.optional(Schema.suspend((): typeof User => User))",
    );
    expect(content).toContain(
      "export const UserService = GrpcService.make(UserService$1, {",
    );
    expect(content).toMatchSnapshot();
  });

  it("emits GrpcSchema.Empty for every field-less message", () => {
    const response = plugin.run(fixtureRequest([], { emptyMessages: true }));

    const content = response.file[0]?.content;
    expect(content).toContain(
      "export const GetUserRequest = GrpcSchema.Empty;",
    );
    expect(content).toContain(
      "export type GetUserRequest = typeof GetUserRequest.Type;",
    );
    expect(content).toContain("export const User = GrpcSchema.Empty;");
  });

  it("emits the annotated Schema.suspend for a recursive self-edge", () => {
    const response = plugin.run(
      fixtureRequest([
        field("next", 1, FieldDescriptorProto_Type.MESSAGE, {
          typeName: ".demo.v1.GetUserRequest",
        }),
      ]),
    );

    // A cyclic edge must break the type recursion with an explicit annotation
    // rather than the self-referential `typeof GetUserRequest` form. The
    // encoded side stays `unknown`: it is a protobuf-es message whose shape
    // may differ from the decoded one (e.g. a Timestamp field).
    const content = response.file[0]?.content;
    expect(content).toContain(
      "next: Schema.optional(Schema.suspend((): Schema.Codec<GetUserRequest, unknown> => GetUserRequest))",
    );
    expect(content).not.toContain("Schema.suspend((): typeof GetUserRequest");
  });

  it("aliases colliding same-name imports from another package", () => {
    // demo.v1.User (declared locally) and other.v1.User (imported) both
    // generate the identifier `User`. Before imports went through
    // protoplugin, the spliced import statement redeclared the local names
    // and the generated file failed to compile (TS2300); protoplugin's
    // collision aliasing renames the foreign symbols instead.
    const response = plugin.run(
      fixtureRequest(
        [
          field("friend", 1, FieldDescriptorProto_Type.MESSAGE, {
            typeName: ".other.v1.User",
          }),
        ],
        {
          dependency: ["demo/v1/other.proto"],
          extraFiles: [
            create(FileDescriptorProtoSchema, {
              name: "demo/v1/other.proto",
              package: "other.v1",
              syntax: "proto3",
              messageType: [
                create(DescriptorProtoSchema, {
                  name: "User",
                  field: [field("id", 1, FieldDescriptorProto_Type.STRING)],
                }),
              ],
            }),
          ],
          methodOutputType: ".other.v1.User",
        },
      ),
    );

    const content = response.file[0]?.content;
    // Local declarations keep their names...
    expect(content).toContain(
      "export class User extends Schema.Opaque<User>()(",
    );
    // ...and every foreign same-name import is aliased.
    expect(content).toContain(
      'import { User as User$1 } from "./other_effect_grpc.js";',
    );
    expect(content).toContain("friend: Schema.optional(User$1)");
    expect(content).toContain(
      "getUser: { input: GetUserRequest, output: User$1 },",
    );
  });

  it("generates a real plugin response from descriptor input", () => {
    const response = plugin.run(fixtureRequest());

    expect(response.file).toHaveLength(1);
    expect(response.file[0]?.name).toBe("demo/v1/user_service_effect_grpc.ts");
    expect(response.file[0]?.content).toContain(
      'export class UserServiceClient extends Context.Service<UserServiceClient, GrpcClient.Client<typeof UserService>>()("demo.v1.UserService/Client") {',
    );
    // protoplugin's standard preamble, above the import block.
    expect(response.file[0]?.content).toMatch(
      /^\/\/ @generated by protoc-gen-effect-grpc /,
    );
    expect(response.file[0]?.content).toContain(
      "// @generated from file demo/v1/user_service.proto (package demo.v1, syntax proto3)",
    );
  });

  it("emits no file for a proto without messages, enums, or services", () => {
    // No explicit guard in the plugin: nothing is printed for an empty model,
    // and protoplugin drops generated files whose content is empty (the
    // preamble alone does not count).
    const response = plugin.run(
      create(CodeGeneratorRequestSchema, {
        fileToGenerate: ["demo/v1/empty.proto"],
        parameter: "target=ts,import_extension=js",
        protoFile: [
          create(FileDescriptorProtoSchema, {
            name: "demo/v1/empty.proto",
            package: "demo.v1",
            syntax: "proto3",
          }),
        ],
      }),
    );

    expect(response.file).toHaveLength(0);
  });

  it("defaults to extensionless imports and honours import_extension", () => {
    // Without import_extension the plugin follows protoplugin's parsed
    // default ("none"): relative imports carry no extension. Node ESM
    // consumers should pass import_extension=js, as every template does.
    const extensionless = plugin.run(
      fixtureRequest(undefined, { parameter: "target=ts" }),
    );
    expect(extensionless.file[0]?.content).toContain(
      'from "./user_service_pb";',
    );
    expect(extensionless.file[0]?.content).not.toContain("_pb.js");

    const withJs = plugin.run(fixtureRequest());
    expect(withJs.file[0]?.content).toContain('from "./user_service_pb.js";');
  });

  it("supports google.protobuf.Empty as a method input or output", () => {
    const response = plugin.run(
      fixtureRequest([], {
        dependency: ["google/protobuf/empty.proto"],
        extraFiles: [file_google_protobuf_empty.proto],
        methodInputType: ".google.protobuf.Empty",
        methodOutputType: ".google.protobuf.Empty",
      }),
    );

    expect(response.file[0]?.content).toContain(
      "getUser: { input: GrpcSchema.Empty, output: GrpcSchema.Empty },",
    );
  });

  it("supports BoolValue as a method input or output", () => {
    const response = plugin.run(
      fixtureRequest([], {
        dependency: [
          "google/protobuf/duration.proto",
          "google/protobuf/wrappers.proto",
        ],
        extraFiles: [
          file_google_protobuf_duration.proto,
          file_google_protobuf_wrappers.proto,
        ],
        methodInputType: ".google.protobuf.BoolValue",
        methodOutputType: ".google.protobuf.Duration",
      }),
    );

    expect(response.file[0]?.content).toContain(
      "getUser: { input: GrpcSchema.BoolValue, output: GrpcSchema.Duration },",
    );
  });

  it("supports non-string map keys", () => {
    const response = plugin.run(
      fixtureRequest(
        [
          field("labels", 1, FieldDescriptorProto_Type.MESSAGE, {
            label: FieldDescriptorProto_Label.REPEATED,
            typeName: ".demo.v1.GetUserRequest.LabelsEntry",
          }),
        ],
        {
          requestNestedTypes: [
            create(DescriptorProtoSchema, {
              name: "LabelsEntry",
              field: [
                field("key", 1, FieldDescriptorProto_Type.INT32),
                field("value", 2, FieldDescriptorProto_Type.STRING),
              ],
              options: create(MessageOptionsSchema, { mapEntry: true }),
            }),
          ],
        },
      ),
    );

    expect(response.file[0]?.content).toContain(
      "labels: Schema.Record(Schema.Number, Schema.String)",
    );
  });

  it("supports enum map value fields", () => {
    const response = plugin.run(
      fixtureRequest(
        [
          field("states", 1, FieldDescriptorProto_Type.MESSAGE, {
            label: FieldDescriptorProto_Label.REPEATED,
            typeName: ".demo.v1.GetUserRequest.StatesEntry",
          }),
        ],
        {
          enumType: [kindEnum],
          requestNestedTypes: [
            create(DescriptorProtoSchema, {
              name: "StatesEntry",
              field: [
                field("key", 1, FieldDescriptorProto_Type.STRING),
                field("value", 2, FieldDescriptorProto_Type.ENUM, {
                  typeName: ".demo.v1.Kind",
                }),
              ],
              options: create(MessageOptionsSchema, { mapEntry: true }),
            }),
          ],
        },
      ),
    );

    expect(response.file[0]?.content).toContain(
      "states: Schema.Record(Schema.String, Kind)",
    );
  });

  it("supports enum oneof fields", () => {
    const response = plugin.run(
      fixtureRequest(
        [
          field("kind", 1, FieldDescriptorProto_Type.ENUM, {
            oneofIndex: 0,
            typeName: ".demo.v1.Kind",
          }),
        ],
        {
          enumType: [kindEnum],
          requestOneofs: [
            create(OneofDescriptorProtoSchema, { name: "lookup" }),
          ],
        },
      ),
    );

    expect(response.file[0]?.content).toContain(
      'Schema.Struct({ case: Schema.Literal("kind"), value: Kind })',
    );
  });

  it("supports Any fields", () => {
    const response = plugin.run(
      fixtureRequest(
        [
          field("payload", 1, FieldDescriptorProto_Type.MESSAGE, {
            typeName: ".google.protobuf.Any",
          }),
        ],
        {
          dependency: ["google/protobuf/any.proto"],
          extraFiles: [file_google_protobuf_any.proto],
        },
      ),
    );

    expect(response.file[0]?.content).toContain(
      "payload: Schema.optional(GrpcSchema.Any)",
    );
  });

  it("emits google.protobuf enums as plain numbers", () => {
    const response = plugin.run(
      fixtureRequest(
        [
          field("nothing", 1, FieldDescriptorProto_Type.ENUM, {
            typeName: ".google.protobuf.NullValue",
          }),
          field("nothings", 2, FieldDescriptorProto_Type.ENUM, {
            label: FieldDescriptorProto_Label.REPEATED,
            typeName: ".google.protobuf.NullValue",
          }),
        ],
        {
          dependency: ["google/protobuf/struct.proto"],
          extraFiles: [file_google_protobuf_struct.proto],
        },
      ),
    );

    const content = response.file[0]?.content;
    expect(content).toContain("nothing: Schema.Number,");
    expect(content).toContain("nothings: Schema.Array(Schema.Number),");
    expect(content).not.toContain("struct_effect_grpc");
  });

  it("imports the service descriptor under protoc-gen-es's export name", () => {
    // `UserSchema` is the descriptor of message `User`, so protoc-gen-es
    // exports the service's descriptor as `UserSchema$`.
    const response = plugin.run(
      fixtureRequest(undefined, { serviceName: "UserSchema" }),
    );

    const content = response.file[0]?.content;
    expect(content).toContain(
      'import { UserSchema$ } from "./user_service_pb.js";',
    );
    expect(content).toContain(
      "export const UserSchema = GrpcService.make(UserSchema$, {",
    );
  });

  it("quotes property keys that are not identifiers", () => {
    const response = plugin.run(
      fixtureRequest([field("_1foo", 1, FieldDescriptorProto_Type.STRING)]),
    );

    expect(response.file[0]?.content).toContain('"1foo": Schema.String,');
  });

  it("fails fast for unsupported proto2 required and default fields", () => {
    for (const [type, typeName] of [
      [FieldDescriptorProto_Type.STRING, ""],
      [FieldDescriptorProto_Type.MESSAGE, ".demo.v1.User"],
      [FieldDescriptorProto_Type.ENUM, ".demo.v1.Kind"],
    ] as const) {
      expectUnsupportedField(
        [
          field("id", 1, type, {
            label: FieldDescriptorProto_Label.REQUIRED,
            typeName,
          }),
        ],
        "proto2 required field demo.v1.GetUserRequest.id",
        { syntax: "proto2", enumType: [kindEnum] },
      );
    }

    for (const [type, typeName, defaultValue] of [
      [FieldDescriptorProto_Type.STRING, "", "demo"],
      [FieldDescriptorProto_Type.ENUM, ".demo.v1.Kind", "KIND_UNSPECIFIED"],
    ] as const) {
      expectUnsupportedField(
        [field("id", 1, type, { typeName, defaultValue })],
        "proto2 default field demo.v1.GetUserRequest.id",
        { syntax: "proto2", enumType: [kindEnum] },
      );
    }
  });
});

describe("name collisions", () => {
  it("fails fast when a message shares a generated client's name", () => {
    expect(() =>
      plugin.run(
        fixtureRequest(undefined, {
          extraMessages: [
            create(DescriptorProtoSchema, { name: "UserServiceClient" }),
          ],
        }),
      ),
    ).toThrow("the generated name UserServiceClient is declared twice");
  });

  it("fails fast for names that are reserved words", () => {
    for (const name of ["eval", "default", "undefined"]) {
      expect(() =>
        plugin.run(
          fixtureRequest(undefined, {
            extraMessages: [create(DescriptorProtoSchema, { name })],
          }),
        ),
      ).toThrow(`the generated name ${name} is a reserved word`);
    }
    expect(() =>
      plugin.run(fixtureRequest(undefined, { serviceName: "delete" })),
    ).toThrow("the generated name delete is a reserved word");
  });
});

describe("plugin options", () => {
  it("fails fast for any target but ts", () => {
    for (const parameter of ["", "target=js+dts", "target=ts+dts"]) {
      expect(() =>
        plugin.run(fixtureRequest(undefined, { parameter })),
      ).toThrow("pass target=ts");
    }
  });
});

const fixtureRequest = (
  requestFields = [field("id", 1, FieldDescriptorProto_Type.STRING)],
  options?: {
    readonly dependency?: ReadonlyArray<string>;
    readonly enumType?: ReadonlyArray<EnumDescriptorProto>;
    readonly extraFiles?: ReadonlyArray<FileDescriptorProto>;
    readonly extraMessages?: ReadonlyArray<DescriptorProto>;
    readonly extraMethods?: ReadonlyArray<MethodDescriptorProto>;
    readonly requestNestedEnums?: ReadonlyArray<EnumDescriptorProto>;
    readonly requestNestedTypes?: ReadonlyArray<DescriptorProto>;
    readonly requestOneofs?: ReadonlyArray<OneofDescriptorProto>;
    readonly syntax?: "proto2" | "proto3";
    readonly methodInputType?: string;
    readonly methodOutputType?: string;
    readonly parameter?: string;
    readonly serviceName?: string;
    /** Strip every message's fields. */
    readonly emptyMessages?: boolean;
  },
) =>
  create(CodeGeneratorRequestSchema, {
    fileToGenerate: ["demo/v1/user_service.proto"],
    parameter: options?.parameter ?? "target=ts,import_extension=js",
    protoFile: [
      ...(options?.extraFiles ?? []),
      create(FileDescriptorProtoSchema, {
        name: "demo/v1/user_service.proto",
        package: "demo.v1",
        syntax: options?.syntax ?? "proto3",
        dependency: [...(options?.dependency ?? [])],
        enumType: [...(options?.enumType ?? [])],
        messageType: [
          create(DescriptorProtoSchema, {
            name: "GetUserRequest",
            field: requestFields,
            enumType: [...(options?.requestNestedEnums ?? [])],
            nestedType: [...(options?.requestNestedTypes ?? [])],
            oneofDecl: [...(options?.requestOneofs ?? [])],
          }),
          create(DescriptorProtoSchema, {
            name: "GetUserResponse",
            field: options?.emptyMessages
              ? []
              : [
                  field("user", 1, FieldDescriptorProto_Type.MESSAGE, {
                    typeName: ".demo.v1.User",
                  }),
                ],
          }),
          create(DescriptorProtoSchema, {
            name: "User",
            field: options?.emptyMessages
              ? []
              : [
                  field("id", 1, FieldDescriptorProto_Type.STRING),
                  field("name", 2, FieldDescriptorProto_Type.STRING),
                  // A singular numeric scalar keeps `Schema.Number` pinned in
                  // the buf-free tier.
                  field("count", 3, FieldDescriptorProto_Type.INT32),
                ],
          }),
          ...(options?.extraMessages ?? []),
        ],
        service: [
          create(ServiceDescriptorProtoSchema, {
            name: options?.serviceName ?? "UserService",
            method: [
              create(MethodDescriptorProtoSchema, {
                name: "GetUser",
                inputType:
                  options?.methodInputType ?? ".demo.v1.GetUserRequest",
                outputType:
                  options?.methodOutputType ?? ".demo.v1.GetUserResponse",
              }),
              ...(options?.extraMethods ?? []),
            ],
          }),
        ],
      }),
    ],
  });

const kindEnum = create(EnumDescriptorProtoSchema, {
  name: "Kind",
  value: [
    create(EnumValueDescriptorProtoSchema, {
      name: "KIND_UNSPECIFIED",
      number: 0,
    }),
  ],
});

const field = (
  name: string,
  number: number,
  type: FieldDescriptorProto_Type,
  options?: {
    readonly defaultValue?: string;
    readonly label?: FieldDescriptorProto_Label;
    readonly oneofIndex?: number;
    readonly typeName?: string;
  },
) =>
  create(FieldDescriptorProtoSchema, {
    name,
    number,
    defaultValue: options?.defaultValue,
    label: options?.label ?? FieldDescriptorProto_Label.OPTIONAL,
    oneofIndex: options?.oneofIndex,
    type,
    typeName: options?.typeName ?? "",
  });

const expectUnsupportedField = (
  requestFields: Parameters<typeof fixtureRequest>[0],
  message: string,
  options?: Parameters<typeof fixtureRequest>[1],
) => {
  expect(() => plugin.run(fixtureRequest(requestFields, options))).toThrow(
    message,
  );
};
