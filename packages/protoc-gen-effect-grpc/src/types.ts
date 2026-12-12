import type { WellKnownKind } from "./wellKnown.js";

export interface GeneratorFile {
  readonly protoFileName: string;
  readonly enums: ReadonlyArray<EnumModel>;
  readonly messages: ReadonlyArray<MessageModel>;
  readonly services: ReadonlyArray<ServiceModel>;
}

export interface EnumModel {
  readonly name: string;
}

export interface MessageModel {
  readonly name: string;
  readonly fields: ReadonlyArray<FieldModel>;
}

export type FieldModel =
  | ScalarFieldModel
  | MessageFieldModel
  | EnumFieldModel
  | WellKnownFieldModel
  | ListFieldModel
  | MapFieldModel
  | OneofFieldModel;

export type FieldValueModel =
  | ScalarFieldModel
  | MessageFieldModel
  | EnumFieldModel
  | WellKnownFieldModel;

export interface ScalarFieldModel {
  readonly kind: "scalar";
  readonly name: string;
  readonly type: ScalarKind;
  readonly unsigned?: boolean;
  readonly optional?: boolean;
}

export interface MessageFieldModel {
  readonly kind: "message";
  readonly name: string;
  readonly messageName: string;
  /** Proto file declaring the message, when it is not the current file. */
  readonly importedFrom?: string;
  readonly optional?: boolean;
}

export interface EnumFieldModel {
  readonly kind: "enum";
  readonly name: string;
  readonly enumName: string;
  /** Proto file declaring the enum, when it is not the current file. */
  readonly importedFrom?: string;
  readonly optional?: boolean;
}

export interface WellKnownFieldModel {
  readonly kind: "well-known";
  readonly name: string;
  readonly type: WellKnownKind;
  readonly optional?: boolean;
}

export interface ListFieldModel {
  readonly kind: "list";
  readonly name: string;
  readonly item: FieldValueModel;
}

export interface MapFieldModel {
  readonly kind: "map";
  readonly name: string;
  readonly key: MapKeyModel;
  readonly value: FieldValueModel;
}

export interface MapKeyModel {
  readonly kind: "map-key";
  readonly type: "number" | "string";
}

export interface OneofFieldModel {
  readonly kind: "oneof";
  readonly name: string;
  readonly cases: ReadonlyArray<OneofCaseModel>;
}

export interface OneofCaseModel {
  readonly name: string;
  readonly value: FieldValueModel;
}

export type ScalarKind = "string" | "number" | "boolean" | "bytes" | "bigint";

export interface ServiceModel {
  readonly name: string;
  readonly typeName: string;
  readonly methods: ReadonlyArray<MethodModel>;
}

export interface MethodModel {
  readonly name: string;
  readonly localName: string;
  readonly kind:
    | "unary"
    | "server-streaming"
    | "client-streaming"
    | "bidi-streaming";
  readonly inputType: MethodTypeModel;
  readonly outputType: MethodTypeModel;
}

/**
 * A method's input or output type. `name` is the identifier everything
 * generated for it derives from — `<name>Schema` and the exported type —
 * while `wellKnown` carries the identity the *descriptor* declared. The two
 * are independent on purpose: a message named `GrpcGoogleProtobufTimestamp`
 * is a plain user message, and reading its generated name back as a
 * well-known made the generator emit that well-known's schema for it.
 */
export interface MethodTypeModel {
  readonly name: string;
  readonly wellKnown?: WellKnownKind;
  /** Proto file declaring the type, when it is not the current file. */
  readonly importedFrom?: string;
}
