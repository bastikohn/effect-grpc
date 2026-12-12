import { create, toBinary } from "@bufbuild/protobuf";
import { fileDesc, serviceDesc } from "@bufbuild/protobuf/codegenv2";
import { base64Encode } from "@bufbuild/protobuf/wire";
import {
  file_google_protobuf_wrappers,
  FileDescriptorProtoSchema,
  type StringValueSchema,
} from "@bufbuild/protobuf/wkt";
import { Context, Effect, Layer, Stream } from "effect";

import * as GrpcClient from "../../src/GrpcClient.js";
import * as GrpcSchema from "../../src/GrpcSchema.js";
import type * as GrpcServer from "../../src/GrpcServer.js";
import * as GrpcService from "../../src/GrpcService.js";

/*
 * The shared fixture: `test.v1.TestService`, one method per call kind, every
 * message a `google.protobuf.StringValue` whose domain value is a bare
 * string. Built the way generated code builds a service — a real protobuf-es
 * descriptor wrapped with `GrpcService.make` — so it travels the wire like
 * any other.
 */

const rpc = (
  name: string,
  streaming: { clientStreaming?: boolean; serverStreaming?: boolean } = {},
) => ({
  name,
  inputType: ".google.protobuf.StringValue",
  outputType: ".google.protobuf.StringValue",
  ...streaming,
});

const file = fileDesc(
  base64Encode(
    toBinary(
      FileDescriptorProtoSchema,
      create(FileDescriptorProtoSchema, {
        name: "test/v1/test.proto",
        package: "test.v1",
        syntax: "proto3",
        service: [
          {
            name: "TestService",
            method: [
              rpc("Get"),
              rpc("Watch", { serverStreaming: true }),
              rpc("Upload", { clientStreaming: true }),
              rpc("Chat", { clientStreaming: true, serverStreaming: true }),
            ],
          },
        ],
      }),
    ),
  ),
  [file_google_protobuf_wrappers],
);

interface Text<Kind> {
  methodKind: Kind;
  input: typeof StringValueSchema;
  output: typeof StringValueSchema;
}

export const TestServiceDesc = serviceDesc<{
  get: Text<"unary">;
  watch: Text<"server_streaming">;
  upload: Text<"client_streaming">;
  chat: Text<"bidi_streaming">;
}>(file, 0);

const text = { input: GrpcSchema.StringValue, output: GrpcSchema.StringValue };

export const TestService = GrpcService.make(TestServiceDesc, {
  get: text,
  watch: text,
  upload: text,
  chat: text,
});

/** The client of {@link TestService}, shaped like a generated one. */
export class TestClient extends Context.Service<
  TestClient,
  GrpcClient.Client<typeof TestService>
>()("test/TestClient") {
  static readonly layer = Layer.effect(
    TestClient,
    GrpcClient.make(TestService),
  );
  static readonly layerTest = GrpcClient.layerTest(TestClient, TestService);
}

/** Handlers for any subset of {@link TestService}'s methods. */
export type Implementation<R = never> = Partial<
  GrpcServer.Implementation<typeof TestService, R>
>;

/** Serves `implementation`; the methods it leaves out answer `unimplemented`. */
export const testHandlers = <R = never>(
  implementation: Implementation<R>,
): GrpcServer.Handlers<R> => ({ service: TestService, implementation });

/** Calls every method once and returns what each call failed with. */
export const failureOfEveryShape = (
  client: GrpcClient.Client<typeof TestService>,
  options?: GrpcClient.CallOptions,
) =>
  Effect.all([
    Effect.flip(client.get("x", options)),
    Effect.flip(Stream.runDrain(client.watch("x", options))),
    Effect.flip(client.upload(Stream.make("x"), options)),
    Effect.flip(Stream.runDrain(client.chat(Stream.make("x"), options))),
  ]);
