import { Effect, Layer, Stream } from "effect";
import { describe, expect, it } from "vitest";

import { GrpcHealth } from "@effect-grpc/effect-grpc";

import { protocol, withServer } from "./support.ts";

describe("grpc.health.v1 e2e", () => {
  it("Check reports server and service statuses over the wire", async () => {
    const result = await Effect.runPromise(
      withHealthServer((health) =>
        Effect.gen(function* () {
          const client = yield* GrpcHealth.HealthClient;

          const overall = yield* client.check({ service: "" });
          yield* health.set("demo.v1.UserService", "SERVING");
          const service = yield* client.check({
            service: "demo.v1.UserService",
          });
          const missing = yield* client
            .check({ service: "demo.v1.Missing" })
            .pipe(Effect.flip);

          return { overall, service, missing };
        }),
      ),
    );

    expect(result.overall).toEqual({ status: "SERVING" });
    expect(result.service).toEqual({ status: "SERVING" });
    expect(result.missing).toMatchObject({
      _tag: "GrpcStatusError",
      code: "not_found",
      message: "unknown service: demo.v1.Missing",
    });
  });

  it("Watch emits the current status and streams changes", async () => {
    const statuses = await Effect.runPromise(
      withHealthServer((health) =>
        Effect.gen(function* () {
          const client = yield* GrpcHealth.HealthClient;
          yield* health.set("demo.v1.UserService", "SERVING");

          return yield* client.watch({ service: "demo.v1.UserService" }).pipe(
            // Flip the server-side status once the initial emission arrives,
            // so the second element is a genuine status change — but write the
            // current status again first: a no-op update must not produce an
            // element, so the second element proves duplicate suppression.
            Stream.tap((response) =>
              response.status === "SERVING"
                ? Effect.flatMap(
                    health.set("demo.v1.UserService", "SERVING"),
                    () => health.set("demo.v1.UserService", "NOT_SERVING"),
                  )
                : Effect.void,
            ),
            Stream.take(2),
            Stream.runCollect,
          );
        }),
      ),
    );

    expect(statuses).toEqual([
      { status: "SERVING" },
      { status: "NOT_SERVING" },
    ]);
  });

  it("Watch reports SERVICE_UNKNOWN until the service registers", async () => {
    const statuses = await Effect.runPromise(
      withHealthServer((health) =>
        Effect.gen(function* () {
          const client = yield* GrpcHealth.HealthClient;

          return yield* client.watch({ service: "demo.v1.Late" }).pipe(
            Stream.tap((response) =>
              response.status === "SERVICE_UNKNOWN"
                ? health.set("demo.v1.Late", "SERVING")
                : Effect.void,
            ),
            Stream.take(2),
            Stream.runCollect,
          );
        }),
      ),
    );

    expect(statuses).toEqual([
      { status: "SERVICE_UNKNOWN" },
      { status: "SERVING" },
    ]);
  });
});

const withHealthServer = <A, E>(
  use: (
    health: GrpcHealth.GrpcHealthService,
  ) => Effect.Effect<A, E, GrpcHealth.HealthClient>,
): Effect.Effect<A, E> =>
  Effect.gen(function* () {
    const health = yield* GrpcHealth.GrpcHealth;
    return yield* withServer({ services: [GrpcHealth.handlers] }, (baseUrl) =>
      use(health).pipe(
        Effect.provide(
          GrpcHealth.HealthClient.layer.pipe(Layer.provide(protocol(baseUrl))),
        ),
      ),
    );
  }).pipe(Effect.provide(GrpcHealth.layer));
