import type { DescService } from "@bufbuild/protobuf";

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
  readonly type: "number" | "string" | "boolean";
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

/** `decimal` is a 64-bit integer as its decimal string (`jstype = JS_STRING`). */
export type ScalarKind =
  | "string"
  | "number"
  | "boolean"
  | "bytes"
  | "bigint"
  | "decimal";

export interface ServiceModel {
  readonly name: string;
  readonly desc: DescService;
  readonly methods: ReadonlyArray<MethodModel>;
}

export interface MethodModel {
  readonly localName: string;
  readonly inputType: MethodTypeModel;
  readonly outputType: MethodTypeModel;
}

/**
 * A method's input or output type: a well-known type, identified by the
 * descriptor (never by its generated name — any `.proto` may declare a
 * message named like one), or a message schema declared in this file or
 * imported from another.
 */
export type MethodTypeModel =
  | { readonly wellKnown: WellKnownKind }
  | {
      readonly name: string;
      /** Proto file declaring the type, when it is not the current file. */
      readonly importedFrom?: string;
    };
