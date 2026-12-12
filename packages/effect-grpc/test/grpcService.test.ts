import { Effect } from "effect";
import { describe, expect, it } from "vitest";

import * as Codec from "../src/internal/codec.js";
import { TestService, TestServiceDesc } from "./support/testService.js";

describe("GrpcService.make", () => {
  it("takes each method's kind, name and descriptor from the service descriptor", () => {
    expect(
      Object.entries(TestService.methods).map(([key, method]) => ({
        key,
        kind: method.kind,
        name: method.name,
        desc: method.desc,
      })),
    ).toEqual([
      {
        key: "get",
        kind: "unary",
        name: "test.v1.TestService/Get",
        desc: TestServiceDesc.method.get,
      },
      {
        key: "watch",
        kind: "server_streaming",
        name: "test.v1.TestService/Watch",
        desc: TestServiceDesc.method.watch,
      },
      {
        key: "upload",
        kind: "client_streaming",
        name: "test.v1.TestService/Upload",
        desc: TestServiceDesc.method.upload,
      },
      {
        key: "chat",
        kind: "bidi_streaming",
        name: "test.v1.TestService/Chat",
        desc: TestServiceDesc.method.chat,
      },
    ]);
    expect(TestService.desc).toBe(TestServiceDesc);
  });
});

describe("codec", () => {
  // The `StringValue` codec: the domain value is the bare string, the wire
  // message `{ value }` — two sides that differ, so a round trip proves a pass.
  const method = TestService.methods.get;

  it("round trips domain values through the method schemas", async () => {
    const results = await Effect.runPromise(
      Effect.all([
        Codec.encodeInput(method, "req"),
        Codec.decodeInput(method, { value: "req" }),
        Codec.encodeOutput(method, "res"),
        Codec.decodeOutput(method, { value: "res" }),
      ]),
    );

    expect(results).toEqual([{ value: "req" }, "req", { value: "res" }, "res"]);
  });

  it("fails a rejected request with invalid_argument and a rejected response with internal", async () => {
    const errors = await Effect.runPromise(
      Effect.all([
        Effect.flip(Codec.encodeInput(method, 42)),
        Effect.flip(Codec.decodeInput(method, { value: 42 })),
        Effect.flip(Codec.encodeOutput(method, 42)),
        Effect.flip(Codec.decodeOutput(method, { value: 42 })),
      ]),
    );

    expect(errors.map((error) => [error.code, error.message])).toEqual([
      ["invalid_argument", "Invalid gRPC request payload"],
      ["invalid_argument", "Invalid gRPC request payload"],
      ["internal", "Invalid gRPC response payload"],
      ["internal", "Invalid gRPC response payload"],
    ]);
  });
});
