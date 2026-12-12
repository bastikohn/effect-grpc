import { Effect, Layer, Result, Stream } from "effect";
import { describe, expect, it } from "vitest";

import { GrpcStatusError } from "@effect-grpc/effect-grpc";
import { UserServiceClient } from "@effect-grpc/simple-proto/generated/demo/v1/user_service_effect_grpc";
import { FeatureShowcaseServiceClient } from "@effect-grpc/simple-proto/generated/features/v1/showcase_effect_grpc";

// Generated clients depend on `GrpcClient.Protocol` alone, so `layerTest`
// runs them end to end against in-process handlers — no sockets, protobuf
// messages, or HTTP/2 — that take and return domain values. `UserService`
// supplies the unary and server-streaming shapes; `FeatureShowcaseService`
// the client- and bidi-streaming ones, covering all four cardinalities.
const clientLayer = Layer.mergeAll(
  UserServiceClient.layerTest({
    getUser: ({ id }) =>
      Effect.succeed({ user: { id, name: "In-Memory User" } }),
    watchUsers: ({ tenantId }) =>
      Stream.make(
        {
          id: tenantId,
          name: "In-Memory User",
          action: "created",
          sequence: 1,
        },
        {
          id: tenantId,
          name: "In-Memory User",
          action: "updated",
          sequence: 2,
        },
      ),
  }),
  FeatureShowcaseServiceClient.layerTest({
    uploadNotes: (requests) =>
      Stream.runCollect(requests).pipe(
        Effect.map((notes) => ({
          count: notes.length,
          joined: notes.map((note) => note.text).join(","),
        })),
      ),
    chat: (requests) =>
      Stream.map(requests, ({ text, sequence }) => ({
        text: `echo:${text}`,
        sequence: sequence + 1,
      })),
  }),
);

describe("generated clients over layerTest", () => {
  it("round-trips all four call shapes", async () => {
    // One test, four independent shapes. `mode: "result"` runs every effect
    // regardless of the others' outcomes and collects each one as a `Result`
    // (plain `Effect.all` would short-circuit on the first failure). Unwrapping
    // with `Result.merge` puts a failure in the value slot, and `expect.soft`
    // keeps going after a mismatch — so every broken shape is reported, and no
    // shape can hide another.
    const result = await Effect.runPromise(
      Effect.all(
        {
          unary: Effect.gen(function* () {
            const client = yield* UserServiceClient;
            return yield* client.getUser({ id: "123" });
          }),
          server: Effect.gen(function* () {
            const client = yield* UserServiceClient;
            return yield* Stream.runCollect(
              client.watchUsers({ tenantId: "demo", count: 2 }),
            );
          }),
          client: Effect.gen(function* () {
            const client = yield* FeatureShowcaseServiceClient;
            return yield* client.uploadNotes(
              Stream.make(
                { text: "alpha" },
                { text: "beta" },
                { text: "gamma" },
              ),
            );
          }),
          bidi: Effect.gen(function* () {
            const client = yield* FeatureShowcaseServiceClient;
            return yield* Stream.runCollect(
              client.chat(
                Stream.make(
                  { text: "hi", sequence: 1 },
                  { text: "there", sequence: 2 },
                ),
              ),
            );
          }),
        },
        { mode: "result" },
      ).pipe(Effect.provide(clientLayer)),
    );

    expect.soft(Result.merge(result.unary)).toEqual({
      user: { id: "123", name: "In-Memory User" },
    });
    expect.soft(Result.merge(result.server)).toEqual([
      { id: "demo", name: "In-Memory User", action: "created", sequence: 1 },
      { id: "demo", name: "In-Memory User", action: "updated", sequence: 2 },
    ]);
    expect.soft(Result.merge(result.client)).toEqual({
      count: 3,
      joined: "alpha,beta,gamma",
    });
    expect.soft(Result.merge(result.bidi)).toEqual([
      { text: "echo:hi", sequence: 2 },
      { text: "echo:there", sequence: 3 },
    ]);
  });

  it("surfaces a handler failure through the client's error channel", async () => {
    const error = await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* UserServiceClient;
        return yield* Effect.flip(client.getUser({ id: "404" }));
      }).pipe(
        Effect.provide(
          UserServiceClient.layerTest({
            getUser: ({ id }) =>
              Effect.fail(GrpcStatusError.notFound(`no such user: ${id}`)),
          }),
        ),
      ),
    );

    expect(error._tag).toBe("GrpcStatusError");
    expect(error.code).toBe("not_found");
    expect(error.message).toBe("no such user: 404");
  });
});
