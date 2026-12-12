import { Effect, Schema, Stream } from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcHealth from "../src/GrpcHealth.js";
import {
  handlerContext,
  serverMethods,
  settle,
} from "./support/serverHarness.js";

describe("GrpcHealth service", () => {
  it("reports the overall server status under the empty service name", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const health = yield* GrpcHealth.make;
        const initial = yield* health.check();
        yield* health.set("", "NOT_SERVING");
        return { initial, drained: yield* health.check("") };
      }),
    );

    // The server starts serving, and `""` is a settable service like any other.
    expect(result).toEqual({ initial: "SERVING", drained: "NOT_SERVING" });
  });

  it("unregisters services on clear", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const health = yield* GrpcHealth.make;
        yield* health.set("demo.v1.UserService", "SERVING");
        yield* health.clear("demo.v1.UserService");
        const error = yield* Effect.flip(health.check("demo.v1.UserService"));
        const watched = yield* Stream.runCollect(
          Stream.take(health.watch("demo.v1.UserService"), 1),
        );
        return { error, watched };
      }),
    );

    expect(result.error).toMatchObject({
      code: "not_found",
      message: "unknown service: demo.v1.UserService",
    });
    expect(result.watched).toEqual(["SERVICE_UNKNOWN"]);
  });

  // The one thing the wire tests cannot see: they assert the status *name*
  // on both ends, so a consistently wrong pair of converters would still
  // round trip. This pins the encoded value itself.
  it("puts the domain status name on the wire as its numeric enum value", async () => {
    const response = await Effect.runPromise(
      serverMethods(GrpcHealth.handlers).pipe(
        Effect.flatMap(({ check }) =>
          settle(check!({ service: "" }, handlerContext())),
        ),
        Effect.provide(GrpcHealth.layer),
      ),
    );

    // `HealthCheckResponse.ServingStatus.SERVING` is 1.
    expect(response).toEqual({ values: [{ status: 1 }] });
  });

  // The wire value of a status is its position in a single array read by both
  // converters, so a reordering stays self-consistent and round trips. The
  // canonical numbering lives in the vendored descriptor; cross-check it there
  // rather than restating it as a second literal list.
  it("agrees with the descriptor on every serving status number", () => {
    const { output } = GrpcHealth.Health.methods.check;
    const servingStatus = GrpcHealth.Health.desc.file.messages
      .find((message) => message.name === "HealthCheckResponse")!
      .nestedEnums.find((nested) => nested.name === "ServingStatus")!;

    expect(servingStatus.values).toHaveLength(4);
    expect(
      servingStatus.values.map((value) => ({
        name: value.name,
        encoded: Schema.encodeUnknownSync(output)({ status: value.name }),
        decoded: Schema.decodeUnknownSync(output)({ status: value.number }),
      })),
    ).toEqual(
      servingStatus.values.map((value) => ({
        name: value.name,
        encoded: { status: value.number },
        decoded: { status: value.name },
      })),
    );
  });
});
